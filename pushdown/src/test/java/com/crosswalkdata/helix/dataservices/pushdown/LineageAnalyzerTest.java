package com.crosswalkdata.helix.dataservices.pushdown;

import static org.junit.jupiter.api.Assertions.*;

import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.pushdown.PipelineGraph.Hop;
import com.crosswalkdata.helix.dataservices.pushdown.PipelineGraph.Step;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class LineageAnalyzerTest {

  /** Table input -> rename -> filter -> calculator -> constants -> service step. */
  static PipelineGraph typical() {
    return new PipelineGraph(List.of(
        Step.source("Read orders", StepKind.TABLE_INPUT, List.of("id", "region", "status", "qty", "price", "amt")),
        Step.of("Rename", StepKind.SELECT_FIELDS).renaming(Map.of("order_id", "id", "amount", "amt",
            "quantity", "qty", "unit_price", "price", "region", "region", "status", "status"))
            .reading("id", "amt", "qty", "price", "region", "status"),
        Step.of("Only open", StepKind.FILTER_ROWS).reading("status"),
        Step.of("Total", StepKind.CALCULATOR).computing("total").reading("quantity", "unit_price"),
        Step.of("Tag", StepKind.ADD_CONSTANTS).computing("source"),
        Step.of("Output", StepKind.PASS_THROUGH)),
        List.of(new Hop("Read orders", "Rename"), new Hop("Rename", "Only open"), new Hop("Only open", "Total"),
            new Hop("Total", "Tag"), new Hop("Tag", "Output")));
  }

  static ServiceDefinition.Lineage find(LineageAnalyzer.Result r, String col) {
    return r.lineage().stream().filter(l -> l.column().equals(col)).findFirst().orElseThrow();
  }

  @Test
  void traceColumnsThroughTransparentSteps() {
    LineageAnalyzer.Result r = LineageAnalyzer.analyse(typical(), "Output",
        List.of("order_id", "region", "status", "amount", "total", "source"));
    assertEquals(new ServiceDefinition.Lineage("order_id", "Read orders", "id", true, null), find(r, "order_id"));
    assertEquals("amt", find(r, "amount").sourceField());
    assertTrue(find(r, "region").transparent());
    assertFalse(find(r, "total").transparent());
    assertEquals("computed by step Total", find(r, "total").barrier());
    assertEquals("computed by step Tag", find(r, "source").barrier());

    ServiceDefinition.SourcePlan src = r.sources().get(0);
    assertEquals("Read orders", src.step());
    assertEquals("TABLE_INPUT", src.kind());
    assertFalse(src.rowForRow(), "a filter step drops rows");
    // fields the steps read themselves, as source fields
    assertEquals(List.of("id", "amt", "qty", "price", "region", "status").stream().sorted().toList(),
        src.requiredFields().stream().sorted().toList());
    assertTrue(r.warnings().stream().anyMatch(w -> w.startsWith("Row limits are not pushed")), r.warnings().toString());
  }

  @Test
  void swappedNamesAreTracked() {
    PipelineGraph g = new PipelineGraph(List.of(
        Step.source("In", StepKind.CONNECTOR_INPUT, List.of("a", "b")),
        Step.of("Swap", StepKind.SELECT_FIELDS).renaming(Map.of("a", "b", "b", "a"))),
        List.of(new Hop("In", "Swap")));
    LineageAnalyzer.Result r = LineageAnalyzer.analyse(g, "Swap", List.of("a", "b"));
    assertEquals("b", find(r, "a").sourceField());
    assertEquals("a", find(r, "b").sourceField());
    assertTrue(r.sources().get(0).rowForRow());
  }

  @Test
  void barriersStopPushDown() {
    // a step with two inputs (a join)
    PipelineGraph join = new PipelineGraph(List.of(
        Step.source("A", StepKind.TABLE_INPUT, List.of("x")), Step.source("B", StepKind.TABLE_INPUT, List.of("y")),
        Step.of("Join", StepKind.OTHER)), List.of(new Hop("A", "Join"), new Hop("B", "Join")));
    LineageAnalyzer.Result r = LineageAnalyzer.analyse(join, "Join", List.of("x", "y"));
    assertTrue(r.sources().isEmpty());
    assertFalse(find(r, "x").transparent());
    assertTrue(find(r, "x").barrier().contains("does not pass columns through"), find(r, "x").barrier());

    PipelineGraph merge = new PipelineGraph(List.of(
        Step.source("A", StepKind.TABLE_INPUT, List.of("x")), Step.source("B", StepKind.TABLE_INPUT, List.of("x")),
        Step.of("Out", StepKind.PASS_THROUGH)), List.of(new Hop("A", "Out"), new Hop("B", "Out")));
    assertEquals("step Out has 2 inputs", find(LineageAnalyzer.analyse(merge, "Out", List.of("x")), "x").barrier());

    PipelineGraph file = new PipelineGraph(List.of(Step.source("CSV", StepKind.OTHER_INPUT, List.of("x")),
        Step.of("Out", StepKind.PASS_THROUGH)), List.of(new Hop("CSV", "Out")));
    assertEquals("source step CSV takes no push-down",
        find(LineageAnalyzer.analyse(file, "Out", List.of("x")), "x").barrier());

    // a disabled hop does not count as an input
    PipelineGraph disabled = new PipelineGraph(List.of(
        Step.source("A", StepKind.TABLE_INPUT, List.of("x")), Step.source("B", StepKind.TABLE_INPUT, List.of("x")),
        Step.of("Out", StepKind.PASS_THROUGH)), List.of(new Hop("A", "Out"), new Hop("B", "Out", false)));
    assertTrue(find(LineageAnalyzer.analyse(disabled, "Out", List.of("x")), "x").transparent());
  }

  @Test
  void serviceStepCanBeTheSource() {
    PipelineGraph g = new PipelineGraph(List.of(Step.source("Q", StepKind.TABLE_INPUT, List.of("x"))), List.of());
    LineageAnalyzer.Result r = LineageAnalyzer.analyse(g, "Q", List.of("x"));
    assertTrue(find(r, "x").transparent());
    assertTrue(r.sources().get(0).rowForRow());
    assertTrue(r.sources().get(0).requiredFields().isEmpty());
  }
}
