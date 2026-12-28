package com.crosswalkdata.helix.dataservices.pushdown;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** CWDI-500: the pipeline file read into the graph the publish-time analysis works on. */
class KtrGraphTest {

  static String step(String name, String type, String body) {
    return "<step><name>" + name + "</name><type>" + type + "</type>" + body + "</step>";
  }

  static String hop(String from, String to, boolean enabled) {
    return "<hop><from>" + from + "</from><to>" + to + "</to><enabled>" + (enabled ? "Y" : "N") + "</enabled></hop>";
  }

  /** Table input, rename, filter, calculator, constants, then the service step: as LineageAnalyzerTest.typical(). */
  static byte[] typical() {
    String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><transformation><info><name>orders</name></info><order>"
        + hop("Read orders", "Rename", true) + hop("Rename", "Only open", true) + hop("Only open", "Total", true)
        + hop("Total", "Tag", true) + hop("Tag", "Output", true) + hop("Read orders", "Old branch", false)
        + "</order>"
        + step("Read orders", "TableInput", "<sql>SELECT * FROM orders</sql>")
        + step("Rename", "SelectValues", "<fields>"
            + "<field><name>id</name><rename>order_id</rename></field>"
            + "<field><name>amt</name><rename>amount</rename></field>"
            + "<field><name>qty</name><rename>quantity</rename></field>"
            + "<field><name>price</name><rename>unit_price</rename></field>"
            + "<field><name>region</name><rename/></field>"
            + "<field><name>status</name></field>"
            + "<select_unspecified>N</select_unspecified></fields>")
        + step("Only open", "FilterRows", "<compare><condition><negated>N</negated><conditions>"
            + "<condition><leftvalue>status</leftvalue><function>=</function><rightvalue/><value><text>open</text>"
            + "</value></condition></conditions></condition></compare>")
        + step("Total", "Calculator", "<calculation><field_name>total</field_name><calc_type>MULTIPLY</calc_type>"
            + "<field_a>quantity</field_a><field_b>unit_price</field_b><field_c/></calculation>")
        + step("Tag", "Constant", "<fields><field><name>source</name><type>String</type><nullif>erp</nullif></field>"
            + "</fields>")
        + step("Output", "Dummy", "")
        + step("Old branch", "WriteToLog", "")
        + "</transformation>";
    return xml.getBytes(StandardCharsets.UTF_8);
  }

  static final Map<String, List<String>> SOURCE = Map.of("Read orders",
      List.of("id", "region", "status", "qty", "price", "amt"));

  @Test
  void readsStepsKindsAndEnabledHops() throws IOException {
    PipelineGraph g = KtrGraph.read(typical(), SOURCE);
    assertEquals(StepKind.TABLE_INPUT, g.step("Read orders").kind());
    assertEquals(SOURCE.get("Read orders"), g.step("Read orders").fields());
    assertEquals(StepKind.SELECT_FIELDS, g.step("Rename").kind());
    assertEquals("id", g.step("Rename").renames().get("order_id"));
    assertEquals("region", g.step("Rename").renames().get("region"));
    assertEquals(java.util.Set.of("status"), g.step("Only open").reads());
    assertEquals(java.util.Set.of("total"), g.step("Total").computed());
    assertEquals(java.util.Set.of("quantity", "unit_price"), g.step("Total").reads());
    assertEquals(java.util.Set.of("source"), g.step("Tag").computed());
    assertEquals(StepKind.PASS_THROUGH, g.step("Output").kind());
    assertEquals(5, g.hops().size(), "the disabled hop is left out");
  }

  @Test
  void theAnalysisOverTheFileMatchesTheHandBuiltGraph() throws IOException {
    List<String> cols = List.of("order_id", "amount", "region", "total", "source");
    LineageAnalyzer.Result fromFile = LineageAnalyzer.analyse(KtrGraph.read(typical(), SOURCE), "Output", cols);
    LineageAnalyzer.Result byHand = LineageAnalyzer.analyse(LineageAnalyzerTest.typical(), "Output", cols);
    assertEquals(byHand.lineage(), fromFile.lineage());
    assertEquals(byHand.sources(), fromFile.sources());
    ServiceDefinition.Lineage id = fromFile.lineage().get(0);
    assertTrue(id.transparent());
    assertEquals("id", id.sourceField());
  }

  @Test
  void unknownStepsAreBarriersAndSourcesWithoutInputsAreOtherInputs() throws IOException {
    String xml = "<transformation><order>" + hop("Rows", "Script", true) + hop("Script", "Out", true) + "</order>"
        + step("Rows", "RowGenerator", "") + step("Script", "ScriptValueMod", "") + step("Out", "Dummy", "")
        + "</transformation>";
    PipelineGraph g = KtrGraph.read(xml.getBytes(StandardCharsets.UTF_8), Map.of());
    assertEquals(StepKind.OTHER_INPUT, g.step("Rows").kind());
    assertEquals(StepKind.OTHER, g.step("Script").kind());
    LineageAnalyzer.Result r = LineageAnalyzer.analyse(g, "Out", List.of("x"));
    assertFalse(r.lineage().get(0).transparent());
    assertTrue(r.warnings().get(0).startsWith("Nothing is pushed down"), r.warnings().toString());
  }

  @Test
  void aConnectorInputIsAPushDownSource() throws IOException {
    String xml = "<transformation><order>" + hop("Read", "Out", true) + hop("Feed", "Lookup", true) + "</order>"
        + step("Read", "HelixConnectorInput", "") + step("Out", "Dummy", "")
        + step("Feed", "RowGenerator", "") + step("Lookup", "HelixConnectorInput", "") + "</transformation>";
    PipelineGraph g = KtrGraph.read(xml.getBytes(StandardCharsets.UTF_8), Map.of("Read", List.of("id", "region")));
    assertEquals(StepKind.CONNECTOR_INPUT, g.step("Read").kind());
    assertEquals(StepKind.OTHER, g.step("Lookup").kind(), "a connector read fed by rows is not a source");
    LineageAnalyzer.Result r = LineageAnalyzer.analyse(g, "Out", List.of("id", "region"));
    assertTrue(r.lineage().get(0).transparent());
    assertEquals("CONNECTOR_INPUT", r.sources().get(0).kind());
  }

  @Test
  void aMongoDbInputWithAFindQueryIsAPushDownSource() throws IOException {
    String xml = "<transformation><order>" + hop("Find", "Out", true) + hop("Json", "Out2", true)
        + hop("Pipe", "Out3", true) + hop("Feed", "PerRow", true) + "</order>"
        + step("Find", "MongoDbInput", "<json_query>{\"open\": true}</json_query><output_json>N</output_json>"
            + "<query_is_pipeline>N</query_is_pipeline><execute_for_each_row>N</execute_for_each_row>")
        + step("Json", "MongoDbInput", "<output_json>Y</output_json>")
        + step("Pipe", "MongoDbInput", "<query_is_pipeline>Y</query_is_pipeline>")
        + step("Feed", "RowGenerator", "") + step("PerRow", "MongoDbInput", "<execute_for_each_row>Y</execute_for_each_row>")
        + step("Out", "Dummy", "") + step("Out2", "Dummy", "") + step("Out3", "Dummy", "") + "</transformation>";
    PipelineGraph g = KtrGraph.read(xml.getBytes(StandardCharsets.UTF_8), Map.of("Find", List.of("id", "region"),
        "Json", List.of("json"), "Pipe", List.of("id")));
    assertEquals(StepKind.MONGODB_INPUT, g.step("Find").kind());
    assertEquals(StepKind.OTHER_INPUT, g.step("Json").kind(), "whole documents as JSON: nothing to push into");
    assertEquals(StepKind.OTHER_INPUT, g.step("Pipe").kind(), "an aggregation pipeline takes no push-down");
    assertEquals(StepKind.OTHER, g.step("PerRow").kind(), "a query per input row is fed by rows: a barrier");
    LineageAnalyzer.Result r = LineageAnalyzer.analyse(g, "Out", List.of("id", "region"));
    assertTrue(r.lineage().get(0).transparent());
    assertEquals("MONGODB_INPUT", r.sources().get(0).kind());
    assertTrue(LineageAnalyzer.analyse(g, "Out3", List.of("id")).warnings().get(0).startsWith("Nothing is pushed down"));
  }

  @Test
  void selectValuesMetadataChangesAndRemovalsAreNotSourceValues() throws IOException {
    String xml = "<transformation><order>" + hop("Q", "S", true) + hop("S", "Out", true) + "</order>"
        + step("Q", "TableInput", "")
        + step("S", "SelectValues", "<fields><remove><name>secret</name></remove>"
            + "<meta><name>amount</name><rename/><type>String</type></meta></fields>")
        + step("Out", "Dummy", "") + "</transformation>";
    PipelineGraph g = KtrGraph.read(xml.getBytes(StandardCharsets.UTF_8), Map.of("Q", List.of("id", "amount", "secret")));
    LineageAnalyzer.Result r = LineageAnalyzer.analyse(g, "Out", List.of("id", "amount"));
    assertTrue(r.lineage().get(0).transparent());
    assertFalse(r.lineage().get(1).transparent(), "a type change is not the source value: a filter on it can't go down");
  }

  @Test
  void aFileWithADoctypeIsRefused() {
    String xml = "<?xml version=\"1.0\"?><!DOCTYPE t [<!ENTITY x SYSTEM \"file:///etc/hosts\">]><transformation>&x;"
        + "</transformation>";
    assertThrows(IOException.class, () -> KtrGraph.read(xml.getBytes(StandardCharsets.UTF_8), Map.of()));
    assertThrows(IOException.class, () -> KtrGraph.read("<job/>".getBytes(StandardCharsets.UTF_8), Map.of()));
  }

  /**
   * A server may put an older parser first on the class path, which refuses accessExternalDTD (found in the CWDI-500
   * live check): the file is still read, with the JDK's own parser.
   */
  @Test
  void aStricterParserOnTheClassPathDoesNotStopTheReading() throws IOException {
    String key = "javax.xml.parsers.DocumentBuilderFactory";
    String was = System.getProperty(key);
    System.setProperty(key, Strict.class.getName());
    try {
      assertTrue(javax.xml.parsers.DocumentBuilderFactory.newInstance() instanceof Strict, "the stricter one is in place");
      assertEquals(StepKind.TABLE_INPUT, KtrGraph.read(typical(), SOURCE).step("Read orders").kind());
    } finally {
      if (was == null) System.clearProperty(key);
      else System.setProperty(key, was);
    }
  }

  /** Like an older Xerces: refuses the JAXP 1.5 properties. */
  public static final class Strict extends javax.xml.parsers.DocumentBuilderFactory {
    private final javax.xml.parsers.DocumentBuilderFactory d = javax.xml.parsers.DocumentBuilderFactory.newDefaultInstance();

    @Override
    public javax.xml.parsers.DocumentBuilder newDocumentBuilder() throws javax.xml.parsers.ParserConfigurationException {
      return d.newDocumentBuilder();
    }

    @Override
    public void setAttribute(String name, Object value) {
      throw new IllegalArgumentException("Property '" + name + "' is not recognized.");
    }

    @Override
    public Object getAttribute(String name) {
      throw new IllegalArgumentException(name);
    }

    @Override
    public void setFeature(String name, boolean value) throws javax.xml.parsers.ParserConfigurationException {
      d.setFeature(name, value);
    }

    @Override
    public boolean getFeature(String name) throws javax.xml.parsers.ParserConfigurationException {
      return d.getFeature(name);
    }
  }
}
