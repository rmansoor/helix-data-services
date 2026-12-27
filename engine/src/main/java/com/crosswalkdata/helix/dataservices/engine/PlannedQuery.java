package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import java.util.List;
import org.apache.calcite.rel.type.RelDataType;

/**
 * A planned, cacheable query: the executor SQL, the parameter and result types, and one scan per service.
 *
 * @param sql            the client's SQL
 * @param duckSql        the whole query for the executor; service scans are its relations
 * @param duckParamOrder for each executor parameter (in order), the index of the client parameter it binds
 * @param parameterType  client parameter types
 * @param resultType     result column names and types (results are cast to them)
 * @param scans          one scan per service
 * @param logicalPlan    Calcite's optimised logical plan
 * @param explainOnly    true for {@code EXPLAIN ...}: execution returns the plan text
 * @param catalogVersion the catalog version the plan was made against
 * @param planNanos      planning time
 */
public record PlannedQuery(String sql, String duckSql, List<Integer> duckParamOrder, RelDataType parameterType,
                           RelDataType resultType, List<ScanPlan> scans, String logicalPlan, boolean explainOnly,
                           long catalogVersion, long planNanos) {

  /**
   * One scan the executor starts: one per service per query, even when the query reads the service several times
   * (then {@code readOnce} is true and the executor SQL reads it through a MATERIALIZED CTE).
   *
   * @param relation       the name the executor SQL uses
   * @param sourceRelation the name the Arrow stream is registered under
   * @param rootRowForRow  only projections and fully pushed filters lie between this scan and the query result, so a
   *                       client's max rows can be pushed to the scan as a limit
   */
  public record ScanPlan(ServiceCatalog.Entry service, String relation, String sourceRelation, ScanRequest request,
                         int references, List<String> notPushed, boolean rootRowForRow) {
    public boolean readOnce() {
      return references > 1;
    }
  }

  /** The Arrow schema of the result: the plan text for EXPLAIN, else the declared result types. */
  public org.apache.arrow.vector.types.pojo.Schema resultSchema() {
    if (explainOnly) {
      return new org.apache.arrow.vector.types.pojo.Schema(List.of(org.apache.arrow.vector.types.pojo.Field.nullable(
          "PLAN", org.apache.arrow.vector.types.pojo.ArrowType.Utf8.INSTANCE)));
    }
    return ArrowTypes.resultSchema(resultType);
  }

  public int parameterCount() {
    return parameterType.getFieldCount();
  }

  /** The plan, what each scan is asked for and what is not pushed, and the executor SQL. */
  public String explain() {
    return explain(true);
  }

  /**
   * {@link #explain()} with every value of the query shown as {@code ?}: literals in the plan and the executor SQL,
   * pushed filter values and pipeline parameter values. The query history keeps only this (CWDI-499).
   */
  public String explainWithoutValues() {
    return explain(false);
  }

  private String explain(boolean values) {
    java.util.function.UnaryOperator<String> text = values ? t -> t : HistoryRedaction::sql;
    StringBuilder b = new StringBuilder();
    b.append("-- logical plan\n").append(text.apply(logicalPlan));
    for (ScanPlan s : scans) {
      b.append("-- scan ").append(s.service().definition().qualifiedName()).append(" as ").append(s.relation())
          .append(s.readOnce() ? " (read once, used " + s.references() + " times)" : "")
          .append("\n   columns: ").append(s.request().columns())
          .append("\n   pushed filters: ").append(s.request().filters().isEmpty() ? "-" : values ? s.request().filters()
              : s.request().filters().stream().map(ScanRequest.PushedFilter::withoutValues).toList())
          .append("\n   pushed limit: ").append(s.request().limit() == null ? "-" : s.request().limit())
          .append(s.rootRowForRow() ? " (a client's max rows is also pushed)" : "")
          .append("\n   pipeline parameters: ").append(s.request().parameters().isEmpty() ? "-"
              : values ? s.request().parameters() : s.request().parameters().keySet().stream().map(k -> k + "=?").toList())
          .append("\n   not pushed: ").append(s.notPushed().isEmpty() ? "-"
              : String.join("; ", s.notPushed().stream().map(text).toList()))
          .append('\n');
    }
    b.append("-- executor SQL\n").append(text.apply(duckSql)).append('\n');
    return b.toString();
  }
}
