package com.crosswalkdata.helix.dataservices.pushdown;

import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The publish-time analysis (design 5.4): for each service column, its source step and field and whether every step
 * on the way passes it through unchanged; and for the source, whether rows arrive one for one and which fields the
 * steps on the way read themselves. The result is stored in the service definition and drives push-down.
 */
public final class LineageAnalyzer {
  private LineageAnalyzer() {}

  /** The analysis: lineage per column, the push-down plan per source, and warnings for the author. */
  public record Result(List<ServiceDefinition.Lineage> lineage, List<ServiceDefinition.SourcePlan> sources,
                       List<String> warnings) {}

  public static Result analyse(PipelineGraph graph, String serviceStep, List<String> serviceColumns) {
    // the chain from the service step back to its source: every step must have exactly one input
    List<PipelineGraph.Step> chain = new ArrayList<>();
    PipelineGraph.Step cur = graph.step(serviceStep);
    if (cur == null) throw new IllegalArgumentException("no enabled step named " + serviceStep);
    String barrier = null;
    Set<String> seen = new LinkedHashSet<>();
    while (true) {
      if (!seen.add(cur.name())) {
        barrier = "the pipeline loops at step " + cur.name();
        break;
      }
      chain.add(cur);
      if (cur.kind().isSource()) {
        if (!cur.kind().isPushable()) barrier = "source step " + cur.name() + " takes no push-down";
        break;
      }
      if (!cur.kind().isPushable()) {
        barrier = "step " + cur.name() + " (" + cur.kind() + ") does not pass columns through unchanged";
        break;
      }
      List<PipelineGraph.Step> in = graph.inputs(cur.name());
      if (in.size() != 1) {
        barrier = "step " + cur.name() + " has " + in.size() + " inputs";
        break;
      }
      cur = in.get(0);
    }
    if (barrier != null) {
      List<ServiceDefinition.Lineage> l = new ArrayList<>();
      for (String c : serviceColumns) l.add(new ServiceDefinition.Lineage(c, null, null, false, barrier));
      return new Result(l, List.of(), List.of("Nothing is pushed down: " + barrier + "."));
    }

    // walk forward from the source, tracking each field back to its source field
    Collections.reverse(chain);
    PipelineGraph.Step source = chain.get(0);
    Map<String, String> toSource = new HashMap<>();
    for (String f : source.fields()) toSource.put(f, f);
    Map<String, String> computedBy = new HashMap<>();
    Set<String> required = new LinkedHashSet<>();
    boolean rowForRow = true;
    for (PipelineGraph.Step s : chain.subList(1, chain.size())) {
      for (String r : s.reads()) if (toSource.containsKey(r)) required.add(toSource.get(r));
      if (!s.renames().isEmpty()) {
        Map<String, String> next = new HashMap<>(toSource);
        for (String in : s.renames().values()) next.remove(in);
        s.renames().forEach((out, in) -> {
          if (toSource.containsKey(in)) next.put(out, toSource.get(in));
          else next.remove(out);
          if (computedBy.containsKey(in)) computedBy.put(out, computedBy.get(in));
        });
        toSource.clear();
        toSource.putAll(next);
      }
      for (String c : s.computed()) {
        toSource.remove(c);
        computedBy.put(c, s.name());
      }
      rowForRow &= s.kind().isRowForRow();
    }

    List<ServiceDefinition.Lineage> lineage = new ArrayList<>();
    List<String> warnings = new ArrayList<>();
    for (String c : serviceColumns) {
      String src = toSource.get(c);
      if (src != null) {
        lineage.add(new ServiceDefinition.Lineage(c, source.name(), src, true, null));
      } else {
        String by = computedBy.get(c);
        String why = by != null ? "computed by step " + by : "not found in source step " + source.name();
        lineage.add(new ServiceDefinition.Lineage(c, by != null ? by : source.name(), null, false, why));
        warnings.add(c + ": filters on it stay in the query engine (" + why + ")");
      }
    }
    if (!rowForRow) warnings.add("Row limits are not pushed: a step between the source and the service step drops rows.");
    ServiceDefinition.SourcePlan plan = new ServiceDefinition.SourcePlan(source.name(), source.kind().name(), rowForRow,
        new ArrayList<>(required));
    return new Result(lineage, List.of(plan), warnings);
  }
}
