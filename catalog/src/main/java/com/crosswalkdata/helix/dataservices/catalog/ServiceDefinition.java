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
    Instant publishedAt,
    List<SourcePlan> sources,
    List<ColumnParameter> columnParameters,
    String onRowLimit) {

  public static final int FORMAT = 1;

  /**
   * {@link #onRowLimit()} for a service whose scans may stop at the row limit and return the rows read up to there,
   * with a warning (CWDI-517). Any other value, or none, fails the query with HDS-ROW-LIMIT.
   */
  public static final String CUT_AT_ROW_LIMIT = "cut";

  public ServiceDefinition {
    columns = columns == null ? List.of() : List.copyOf(columns);
    parameters = parameters == null ? List.of() : List.copyOf(parameters);
    lineage = lineage == null ? List.of() : List.copyOf(lineage);
    sources = sources == null ? List.of() : List.copyOf(sources);
    columnParameters = columnParameters == null ? List.of() : List.copyOf(columnParameters);
    onRowLimit = CUT_AT_ROW_LIMIT.equals(onRowLimit) ? onRowLimit : null; // the default (fail) is not written
  }

  /** A definition published before CWDI-517: a query that reaches the row limit fails. */
  public ServiceDefinition(int format, String name, String project, String description, PipelineRef pipeline,
                           String step, List<Column> columns, List<Parameter> parameters, List<Lineage> lineage,
                           Cache cache, String publishedBy, Instant publishedAt, List<SourcePlan> sources,
                           List<ColumnParameter> columnParameters) {
    this(format, name, project, description, pipeline, step, columns, parameters, lineage, cache, publishedBy,
        publishedAt, sources, columnParameters, null);
  }

  /** Whether a scan that reaches its row limit returns the rows read up to there, with a warning (CWDI-517). */
  public boolean cutsAtRowLimit() {
    return CUT_AT_ROW_LIMIT.equals(onRowLimit);
  }

  /** A definition without a push-down plan: nothing is pushed into the pipeline's sources. */
  public ServiceDefinition(int format, String name, String project, String description, PipelineRef pipeline,
                           String step, List<Column> columns, List<Parameter> parameters, List<Lineage> lineage,
                           Cache cache, String publishedBy, Instant publishedAt) {
    this(format, name, project, description, pipeline, step, columns, parameters, lineage, cache, publishedBy,
        publishedAt, null, null);
  }

  /**
   * A source step the service's rows come from, as the publish-time analysis found it (CWDI-493).
   *
   * @param step           the source step's name
   * @param kind           TABLE_INPUT, CONNECTOR_INPUT or MONGODB_INPUT; other sources get nothing pushed
   * @param rowForRow      every step between this source and the service step passes rows one for one (no filter,
   *                       no aggregate, no join): only then may a row limit be pushed
   * @param requiredFields source fields that steps on the way read themselves (always fetched)
   */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public record SourcePlan(String step, String kind, boolean rowForRow, List<String> requiredFields) {
    public SourcePlan {
      requiredFields = requiredFields == null ? List.of() : List.copyOf(requiredFields);
    }
  }

  /** An equality or IN filter on {@code column} also sets {@code pipelineParameter} for the run (design 5.4). */
  public record ColumnParameter(String column, String pipelineParameter) {}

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
