package com.crosswalkdata.helix.dataservices.catalog;

import java.time.Clock;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Publishes and unpublishes services (design section 3, "Published version"). Publishing writes the {@code .hds} file
 * next to the pipeline, pinning the pipeline version and recording typed columns, parameters and lineage. Studio
 * Pipelines (CWDI-500) supplies the step's fields and the lineage analysis.
 */
public final class Publisher {

  /** What the author publishes. {@code declared} narrows column types where the design allows it. */
  public record Request(String project, String name, String description, String pipelinePath, String pipelineVersion,
                        String step, List<PipelineField> fields, Map<String, TypeMapping.Declared> declared,
                        List<ServiceDefinition.Parameter> parameters, List<ServiceDefinition.Lineage> lineage,
                        ServiceDefinition.Cache cache, String user, List<ServiceDefinition.SourcePlan> sources,
                        List<ServiceDefinition.ColumnParameter> columnParameters, String onRowLimit) {

    /** A request whose service fails a query at the row limit (the default). */
    public Request(String project, String name, String description, String pipelinePath, String pipelineVersion,
                   String step, List<PipelineField> fields, Map<String, TypeMapping.Declared> declared,
                   List<ServiceDefinition.Parameter> parameters, List<ServiceDefinition.Lineage> lineage,
                   ServiceDefinition.Cache cache, String user, List<ServiceDefinition.SourcePlan> sources,
                   List<ServiceDefinition.ColumnParameter> columnParameters) {
      this(project, name, description, pipelinePath, pipelineVersion, step, fields, declared, parameters, lineage,
          cache, user, sources, columnParameters, null);
    }

    /** A request without a push-down plan. */
    public Request(String project, String name, String description, String pipelinePath, String pipelineVersion,
                   String step, List<PipelineField> fields, Map<String, TypeMapping.Declared> declared,
                   List<ServiceDefinition.Parameter> parameters, List<ServiceDefinition.Lineage> lineage,
                   ServiceDefinition.Cache cache, String user) {
      this(project, name, description, pipelinePath, pipelineVersion, step, fields, declared, parameters, lineage,
          cache, user, null, null, null);
    }
  }

  public record Result(ServiceDefinition definition, String path, List<String> warnings) {}

  private final DefinitionStore store;
  private final ServiceCatalog catalog;
  private final Clock clock;

  public Publisher(DefinitionStore store, ServiceCatalog catalog, Clock clock) {
    this.store = store;
    this.catalog = catalog;
    this.clock = clock;
  }

  /** The definition file of a service: next to its pipeline, named after the service. */
  public static String definitionPath(String pipelinePath, String serviceName) {
    int slash = pipelinePath.lastIndexOf('/');
    if (!pipelinePath.startsWith("/") || slash < 0) {
      throw new PublishException("HDS-PIPELINE", "pipeline path must be an absolute repository path: " + pipelinePath);
    }
    return pipelinePath.substring(0, slash + 1) + serviceName + DefinitionStore.EXTENSION;
  }

  public Result publish(Request r) {
    Result prepared = prepare(r);
    store.write(prepared.path(), DefinitionJson.write(prepared.definition()));
    catalog.onSaved(prepared.path());
    return prepared;
  }

  /**
   * Checks a request and builds its definition and warnings without writing anything: what Studio Pipelines shows
   * before Publish, and the draft its Test tab queries (CWDI-500).
   */
  public Result prepare(Request r) {
    Names.check("Service", r.name());
    String project = catalog.projects().find(r.project() == null ? ProjectList.DEFAULT : r.project());
    if (project == null) {
      throw new PublishException("HDS-PROJECT", "project " + r.project() + " is not in the project list "
          + catalog.projects().names());
    }
    if (r.step() == null || r.step().isBlank()) throw new PublishException("HDS-STEP", "the service step is required");
    if (r.pipelineVersion() == null || r.pipelineVersion().isBlank()) {
      throw new PublishException("HDS-PIPELINE", "the pipeline version to pin is required");
    }
    if (r.fields() == null || r.fields().isEmpty()) throw new PublishException("HDS-COLUMNS", "the step has no fields");
    String path = definitionPath(r.pipelinePath(), r.name());
    catalog.get(project, r.name()).ifPresent(existing -> {
      if (!existing.path().equals(path)) {
        throw new PublishException("HDS-DUPLICATE", project + "." + r.name() + " is already published by "
            + existing.path());
      }
    });

    List<String> warnings = new ArrayList<>();
    List<ServiceDefinition.Column> columns = new ArrayList<>();
    Set<String> seen = new HashSet<>();
    Map<String, TypeMapping.Declared> declared = r.declared() == null ? Map.of() : r.declared();
    for (PipelineField f : r.fields()) {
      if (f.name() == null || f.name().isBlank() || f.name().length() > 128 || f.name().chars().anyMatch(c -> c < 32)) {
        throw new PublishException("HDS-NAME", "column name '" + f.name() + "' is empty, too long or has control characters");
      }
      if (!seen.add(Names.key(f.name()))) {
        throw new PublishException("HDS-COLUMNS", "two columns are named " + f.name() + " (names ignore case)");
      }
      TypeMapping.Mapped m;
      try {
        m = TypeMapping.map(f, declared.get(f.name()));
      } catch (IllegalArgumentException e) {
        throw new PublishException("HDS-TYPE", e.getMessage());
      }
      warnings.addAll(m.warnings());
      columns.add(new ServiceDefinition.Column(f.name(), m.type(), !f.notNull(), f.type().name()));
    }
    for (String d : declared.keySet()) {
      if (!seen.contains(Names.key(d))) throw new PublishException("HDS-COLUMNS", "declared type for unknown column " + d);
    }
    Set<String> params = new HashSet<>();
    for (ServiceDefinition.Parameter p : r.parameters() == null ? List.<ServiceDefinition.Parameter>of() : r.parameters()) {
      Names.check("Parameter", p.name());
      if (!params.add(Names.key(p.name()))) throw new PublishException("HDS-PARAMETERS", "two parameters are named " + p.name());
      if (p.type() == null) throw new PublishException("HDS-PARAMETERS", "parameter " + p.name() + " needs a type");
      if (p.pipelineParameter() == null || p.pipelineParameter().isBlank()) {
        throw new PublishException("HDS-PARAMETERS", "parameter " + p.name() + " must name a pipeline parameter");
      }
    }
    for (ServiceDefinition.Lineage l : r.lineage() == null ? List.<ServiceDefinition.Lineage>of() : r.lineage()) {
      if (!seen.contains(Names.key(l.column()))) throw new PublishException("HDS-LINEAGE", "lineage for unknown column " + l.column());
      if (!l.transparent()) warnings.add(l.column() + ": not pushed down: " + (l.barrier() == null ? "barrier step" : l.barrier()));
    }
    for (ServiceDefinition.ColumnParameter cp : r.columnParameters() == null
        ? List.<ServiceDefinition.ColumnParameter>of() : r.columnParameters()) {
      if (!seen.contains(Names.key(cp.column()))) {
        throw new PublishException("HDS-PARAMETERS", "parameter mapping for unknown column " + cp.column());
      }
      if (cp.pipelineParameter() == null || cp.pipelineParameter().isBlank()) {
        throw new PublishException("HDS-PARAMETERS", "the mapping for column " + cp.column()
            + " must name a pipeline parameter");
      }
    }
    ServiceDefinition def = new ServiceDefinition(ServiceDefinition.FORMAT, r.name(), project, r.description(),
        new ServiceDefinition.PipelineRef(r.pipelinePath(), r.pipelineVersion()), r.step(), columns, r.parameters(),
        r.lineage(), r.cache() == null ? ServiceDefinition.Cache.DEFAULT : r.cache(), r.user(), clock.instant(),
        r.sources(), r.columnParameters(), validRowLimit(r.onRowLimit()));
    return new Result(def, path, List.copyOf(warnings));
  }

  private static String validRowLimit(String onRowLimit) {
    if (onRowLimit == null || onRowLimit.isBlank() || onRowLimit.equals("fail")) return null;
    if (!onRowLimit.equals(ServiceDefinition.CUT_AT_ROW_LIMIT)) {
      throw new PublishException("HDS-DEFINITION", "onRowLimit must be fail or cut, not " + onRowLimit);
    }
    return onRowLimit;
  }

  /** Unpublishes: deletes the definition file. The pipeline is not touched. */
  public void unpublish(String project, String name) {
    ServiceCatalog.Entry e = catalog.get(project, name).orElseThrow(() ->
        new PublishException("HDS-NOT-FOUND", "no published service " + project + "." + name));
    store.delete(e.path());
    catalog.onDeleted(e.path());
  }
}
