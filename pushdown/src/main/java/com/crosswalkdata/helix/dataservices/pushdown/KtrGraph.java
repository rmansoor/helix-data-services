package com.crosswalkdata.helix.dataservices.pushdown;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.SAXException;

/**
 * Reads a pipeline file ({@code .ktr} XML) into the {@link PipelineGraph} the publish-time analysis needs (CWDI-500),
 * without any pipeline engine: steps, their kinds, the fields each step reads, renames or computes, and the enabled
 * hops. What a source step produces is not in the file (a database query's columns come from the database), so the
 * caller gives it: Studio Pipelines knows the fields leaving each step.
 *
 * <p>Step types it does not know are {@link StepKind#OTHER}, a barrier: push-down stops there, and the query engine
 * still applies the whole query, so an unknown step costs speed, never correctness.
 */
public final class KtrGraph {

  /** The step types with their own kind; every other type is OTHER, or OTHER_INPUT when nothing feeds it. */
  static final Map<String, StepKind> KINDS = Map.of(
      "TableInput", StepKind.TABLE_INPUT,
      "HelixConnectorInput", StepKind.CONNECTOR_INPUT, // the Connector input of helix-connectors-kettle (CWDI-511)
      "MongoDbInput", StepKind.MONGODB_INPUT,
      "SelectValues", StepKind.SELECT_FIELDS,
      "FilterRows", StepKind.FILTER_ROWS,
      "Constant", StepKind.ADD_CONSTANTS,
      "SortRows", StepKind.SORT,
      "Calculator", StepKind.CALCULATOR,
      "Dummy", StepKind.PASS_THROUGH);

  private KtrGraph() {
  }

  /**
   * @param ktr          the pipeline file's bytes
   * @param sourceFields the fields leaving each step that has no input (by step name); steps not listed produce none
   */
  public static PipelineGraph read(byte[] ktr, Map<String, List<String>> sourceFields) throws IOException {
    Document doc = parse(ktr);
    Element root = doc.getDocumentElement();
    if (!"transformation".equals(root.getTagName())) throw new IOException("not a pipeline file (" + root.getTagName() + ")");

    List<PipelineGraph.Hop> hops = new ArrayList<>();
    Set<String> fed = new HashSet<>();
    for (Element order : children(root, "order")) {
      for (Element hop : children(order, "hop")) {
        if (!"N".equalsIgnoreCase(text(hop, "enabled"))) {
          String from = text(hop, "from");
          String to = text(hop, "to");
          if (from != null && to != null) {
            hops.add(new PipelineGraph.Hop(from, to));
            fed.add(to);
          }
        }
      }
    }

    List<PipelineGraph.Step> steps = new ArrayList<>();
    Set<String> names = new HashSet<>();
    for (Element s : children(root, "step")) {
      String name = text(s, "name");
      String type = text(s, "type");
      if (name == null || type == null || !names.add(name)) continue;
      StepKind kind = KINDS.getOrDefault(type, StepKind.OTHER);
      if (kind == StepKind.MONGODB_INPUT && !findQuery(s)) kind = StepKind.OTHER_INPUT;
      if (!fed.contains(name) && !kind.isSource()) kind = StepKind.OTHER_INPUT; // nothing feeds it: a source
      if (fed.contains(name) && kind.isSource()) kind = StepKind.OTHER;          // a query step fed by rows
      List<String> fields = kind.isSource() ? sourceFields.getOrDefault(name, List.of()) : List.of();
      PipelineGraph.Step step = new PipelineGraph.Step(name, kind, fields, null, null, null, true);
      steps.add(switch (kind) {
        case SELECT_FIELDS -> selectValues(step, s);
        case FILTER_ROWS -> step.reading(conditionFields(s).toArray(String[]::new));
        case ADD_CONSTANTS -> step.computing(names(child(s, "fields"), "field", "name").toArray(String[]::new));
        case SORT -> step.reading(names(child(s, "fields"), "field", "name").toArray(String[]::new));
        case CALCULATOR -> calculator(step, s);
        default -> step;
      });
    }
    return new PipelineGraph(steps, hops);
  }

  /**
   * A MongoDB input takes push-down only when it reads documents into fields with a find query (CWDI-525): not when it
   * outputs whole documents as JSON, runs an aggregation pipeline, or runs once per input row.
   */
  private static boolean findQuery(Element s) {
    return !"Y".equalsIgnoreCase(text(s, "output_json")) && !"Y".equalsIgnoreCase(text(s, "query_is_pipeline"))
        && !"Y".equalsIgnoreCase(text(s, "execute_for_each_row"));
  }

  /**
   * Select values: the select list renames (out to in) and is read; a removed field is gone; a field whose metadata
   * changes (type, length, format) is no longer the source's value, so it counts as computed here.
   */
  private static PipelineGraph.Step selectValues(PipelineGraph.Step step, Element s) {
    Element fields = child(s, "fields");
    Map<String, String> renames = new LinkedHashMap<>();
    Set<String> reads = new LinkedHashSet<>();
    Set<String> computed = new LinkedHashSet<>();
    if (fields != null) {
      for (Element f : children(fields, "field")) {
        String in = text(f, "name");
        if (in == null) continue;
        String out = text(f, "rename");
        renames.put(out == null || out.isBlank() ? in : out, in);
        reads.add(in);
      }
      for (Element m : children(fields, "meta")) {
        String in = text(m, "name");
        if (in == null) continue;
        String out = text(m, "rename");
        computed.add(out == null || out.isBlank() ? in : out);
      }
      for (Element r : children(fields, "remove")) {
        String in = text(r, "name");
        if (in != null) computed.add(in); // gone from the rows: never a source column any more
      }
    }
    return new PipelineGraph.Step(step.name(), step.kind(), step.fields(), renames, computed, reads, true);
  }

  private static PipelineGraph.Step calculator(PipelineGraph.Step step, Element s) {
    Set<String> computed = new LinkedHashSet<>();
    Set<String> reads = new LinkedHashSet<>();
    for (Element c : children(s, "calculation")) {
      String out = text(c, "field_name");
      if (out != null) computed.add(out);
      for (String in : List.of("field_a", "field_b", "field_c")) {
        String v = text(c, in);
        if (v != null && !v.isBlank()) reads.add(v);
      }
    }
    return new PipelineGraph.Step(step.name(), step.kind(), step.fields(), null, computed, reads, true);
  }

  /** Every field a filter condition names, on either side, at any depth. */
  private static Set<String> conditionFields(Element s) {
    Set<String> out = new LinkedHashSet<>();
    NodeList all = s.getElementsByTagName("condition");
    for (int i = 0; i < all.getLength(); i++) {
      Element c = (Element) all.item(i);
      for (String side : List.of("leftvalue", "rightvalue")) {
        String v = text(c, side);
        if (v != null && !v.isBlank()) out.add(v);
      }
    }
    return out;
  }

  private static List<String> names(Element parent, String tag, String nameTag) {
    List<String> out = new ArrayList<>();
    if (parent == null) return out;
    for (Element e : children(parent, tag)) {
      String n = text(e, nameTag);
      if (n != null && !n.isBlank()) out.add(n);
    }
    return out;
  }

  /**
   * The pipeline's own parameters ({@code <info><parameters>}), by name in file order, each with its default value
   * (null when it has none). CWDI-622: a service may only set parameters the pipeline declares.
   */
  public static Map<String, String> parameters(byte[] ktr) throws IOException {
    Element root = parse(ktr).getDocumentElement();
    if (!"transformation".equals(root.getTagName())) throw new IOException("not a pipeline file (" + root.getTagName() + ")");
    Map<String, String> out = new LinkedHashMap<>();
    Element info = child(root, "info");
    Element params = info == null ? null : child(info, "parameters");
    if (params == null) return out;
    for (Element p : children(params, "parameter")) {
      String name = text(p, "name");
      if (name == null || name.isEmpty()) continue;
      String def = text(p, "default_value");
      out.putIfAbsent(name, def == null || def.isEmpty() ? null : def);
    }
    return out;
  }

  private static Document parse(byte[] xml) throws IOException {
    try {
      // The JDK's own parser: a server may put an older Xerces first on the class path, which refuses the settings
      // below (it doesn't know accessExternalDTD).
      DocumentBuilderFactory f = DocumentBuilderFactory.newDefaultInstance();
      f.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
      f.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
      f.setXIncludeAware(false);
      f.setExpandEntityReferences(false);
      f.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
      f.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
      DocumentBuilder b = f.newDocumentBuilder();
      b.setErrorHandler(null);
      return b.parse(new ByteArrayInputStream(xml));
    } catch (ParserConfigurationException | SAXException | IllegalArgumentException e) {
      // IllegalArgumentException: a parser that refuses a setting; never taken for a missing step.
      throw new IOException("the pipeline file can't be read: " + e.getMessage(), e);
    }
  }

  private static List<Element> children(Element parent, String tag) {
    List<Element> out = new ArrayList<>();
    for (Node n = parent.getFirstChild(); n != null; n = n.getNextSibling()) {
      if (n instanceof Element e && e.getTagName().equals(tag)) out.add(e);
    }
    return out;
  }

  private static Element child(Element parent, String tag) {
    List<Element> c = children(parent, tag);
    return c.isEmpty() ? null : c.get(0);
  }

  private static String text(Element parent, String tag) {
    Element c = child(parent, tag);
    if (c == null) return null;
    String t = c.getTextContent();
    return t == null ? null : t.trim();
  }
}
