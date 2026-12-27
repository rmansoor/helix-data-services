package com.crosswalkdata.helix.dataservices.engine;

import java.util.List;

/**
 * What the planner asks one service scan for: the columns it needs, the filters that are safe to apply at the source,
 * and a row limit. The engine re-applies the whole query on top, so these are an optimisation only: a source may
 * ignore any of them.
 *
 * @param project  the service's project (SQL schema)
 * @param service  the service name
 * @param columns  the columns to return, in the service's column order
 * @param filters  AND-ed filters the source may apply
 * @param limit    the most rows needed, or null
 */
public record ScanRequest(String project, String service, List<String> columns, List<PushedFilter> filters,
                          Long limit) {

  public ScanRequest {
    columns = List.copyOf(columns);
    filters = List.copyOf(filters);
  }

  /** Operators a source may be asked to apply. */
  public enum Op { EQ, NE, LT, LE, GT, GE, IN, IS_NULL, IS_NOT_NULL, LIKE_PREFIX }

  /**
   * One AND-ed term. {@code values} hold literals (String, Long, BigDecimal, Integer epoch days for DATE, Boolean) or
   * {@link Param} markers until the query's parameters are bound.
   */
  public record PushedFilter(String column, Op op, List<Object> values) {
    public PushedFilter {
      values = java.util.Collections.unmodifiableList(new java.util.ArrayList<>(values)); // may hold null
    }

    @Override
    public String toString() {
      String o = switch (op) {
        case EQ -> "=";
        case NE -> "<>";
        case LT -> "<";
        case LE -> "<=";
        case GT -> ">";
        case GE -> ">=";
        default -> op.name();
      };
      return column + " " + o + (values.isEmpty() ? "" : " " + (op == Op.IN ? values : values.get(0)));
    }
  }

  /** A reference to the n-th (0-based) bound parameter of the query. */
  public record Param(int index) {
    @Override
    public String toString() {
      return "?" + (index + 1);
    }
  }

  public ScanRequest withResolvedParams(List<Object> params) {
    List<PushedFilter> resolved = filters.stream()
        .map(f -> new PushedFilter(f.column(), f.op(),
            f.values().stream().map(v -> v instanceof Param p ? params.get(p.index()) : v).toList()))
        .toList();
    return new ScanRequest(project, service, columns, resolved, limit);
  }

  @Override
  public String toString() {
    return project + "." + service + " columns=" + columns + " filters=" + filters + " limit=" + limit;
  }
}
