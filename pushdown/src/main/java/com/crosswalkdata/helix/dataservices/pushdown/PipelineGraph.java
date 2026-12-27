package com.crosswalkdata.helix.dataservices.pushdown;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The parts of a pipeline that push-down needs, without any pipeline engine: steps, what each does to fields, and the
 * hops between them. Studio Pipelines (publish) and the worker plugin build it from the real pipeline.
 */
public record PipelineGraph(List<Step> steps, List<Hop> hops) {

  public PipelineGraph {
    steps = List.copyOf(steps);
    hops = List.copyOf(hops);
  }

  /**
   * One step.
   *
   * @param name     unique step name
   * @param kind     what it means for push-down
   * @param fields   for sources: the fields it produces
   * @param renames  output field name to input field name (SELECT_FIELDS)
   * @param computed fields this step creates or overwrites (constants, calculations)
   * @param reads    fields this step reads itself: filter conditions, sort keys, calculation inputs, and the select
   *                 list of a SELECT_FIELDS step. They are always fetched from the source.
   * @param enabled  disabled hops and steps are ignored
   */
  public record Step(String name, StepKind kind, List<String> fields, Map<String, String> renames,
                     Set<String> computed, Set<String> reads, boolean enabled) {
    public Step {
      fields = fields == null ? List.of() : List.copyOf(fields);
      renames = renames == null ? Map.of() : Map.copyOf(renames);
      computed = computed == null ? Set.of() : Set.copyOf(computed);
      reads = reads == null ? Set.of() : Set.copyOf(reads);
    }

    public static Step source(String name, StepKind kind, List<String> fields) {
      return new Step(name, kind, fields, null, null, null, true);
    }

    public static Step of(String name, StepKind kind) {
      return new Step(name, kind, null, null, null, null, true);
    }

    public Step reading(String... f) {
      return new Step(name, kind, fields, renames, computed, Set.of(f), enabled);
    }

    public Step computing(String... f) {
      return new Step(name, kind, fields, renames, Set.of(f), reads, enabled);
    }

    public Step renaming(Map<String, String> outToIn) {
      return new Step(name, kind, fields, outToIn, computed, reads, enabled);
    }
  }

  /** A hop from one step to another. */
  public record Hop(String from, String to, boolean enabled) {
    public Hop(String from, String to) {
      this(from, to, true);
    }
  }

  public Step step(String name) {
    for (Step s : steps) if (s.name().equals(name) && s.enabled()) return s;
    return null;
  }

  /** Enabled steps with an enabled hop into {@code name}. */
  public List<Step> inputs(String name) {
    List<Step> out = new ArrayList<>();
    for (Hop h : hops) {
      if (h.enabled() && h.to().equals(name)) {
        Step s = step(h.from());
        if (s != null) out.add(s);
      }
    }
    return out;
  }
}
