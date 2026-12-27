package com.crosswalkdata.helix.dataservices.catalog;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.time.Instant;
import java.util.List;

/**
 * A published data service: the content of one {@code .hds} file (design section 3). It pins a pipeline version and
 * records everything metadata calls need, so the catalog never opens a pipeline.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ServiceDefinition(
    int format,
    String name,
    String project,
    String description,
    PipelineRef pipeline,
    String step,
    List<Column> columns,
    List<Parameter> parameters,
    List<Lineage> lineage,
    Cache cache,
    String publishedBy,
    Instant publishedAt) {

  public static final int FORMAT = 1;

  public ServiceDefinition {
    columns = columns == null ? List.of() : List.copyOf(columns);
    parameters = parameters == null ? List.of() : List.copyOf(parameters);
    lineage = lineage == null ? List.of() : List.copyOf(lineage);
  }

  /** The pipeline file and the repository version that queries run. */
  public record PipelineRef(String path, String version) {}

  /** One column: its SQL type is fixed for this published version. */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public record Column(String name, SqlType type, boolean nullable, String pipelineType) {}

  /** A typed service parameter, mapped to a pipeline parameter; set with bound values, never by text. */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public record Parameter(String name, SqlType type, String pipelineParameter, String defaultValue) {}

  /**
   * Where a column comes from: the source step and field, and whether every step on the way passes it through
   * unchanged and row for row (only then may filters on it be pushed down).
   */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public record Lineage(String column, String sourceStep, String sourceField, boolean transparent, String barrier) {}

  /** Cache settings of the service (CWDI-497 uses them). */
  public record Cache(boolean enabled, long ttlSeconds) {
    public static final Cache DEFAULT = new Cache(true, 600);
  }

  public String qualifiedName() {
    return project + "." + name;
  }
}
