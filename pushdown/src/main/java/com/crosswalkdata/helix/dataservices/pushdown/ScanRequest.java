package com.crosswalkdata.helix.dataservices.pushdown;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What the planner asks one service scan for: the service columns it needs, the filters that are safe to apply at the
 * source, a row limit, and pipeline parameter values. The engine re-applies the whole query on top, so everything here
 * is an optimisation only: a source may ignore any of it (and must say so).
 *
 * @param project    the service's project (SQL schema)
 * @param service    the service name
 * @param columns    the service columns to return, in the service's column order
 * @param filters    AND-ed filters on service columns
 * @param limit      the most rows needed, or null
 * @param parameters pipeline parameter values from column-to-parameter mappings (design 5.4): one value for {@code =},
 *                   several for {@code IN}
 */
public record ScanRequest(String project, String service, List<String> columns, List<PushedFilter> filters,
                          Long limit, Map<String, List<Object>> parameters) {

  public ScanRequest {
    columns = List.copyOf(columns);
    filters = List.copyOf(filters);
    parameters = parameters == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(parameters));
  }

  public ScanRequest(String project, String service, List<String> columns, List<PushedFilter> filters, Long limit) {
    this(project, service, columns, filters, limit, Map.of());
  }

  /** Operators a source may be asked to apply. AND and OR hold nested {@link PushedFilter}s as values. */
  public enum Op { EQ, NE, LT, LE, GT, GE, IN, IS_NULL, IS_NOT_NULL, LIKE_PREFIX, AND, OR }

  /**
   * One term. {@code values} hold literals (String, Long, BigDecimal, Integer epoch days for DATE, Boolean, or null) or
   * {@link Param} markers until the query's parameters are bound; for AND/OR they hold the nested terms and
   * {@code column} is null.
   */
  public record PushedFilter(String column, Op op, List<Object> values) {
    public PushedFilter {
      values = Collections.unmodifiableList(new ArrayList<>(values)); // may hold null
    }

    public static PushedFilter or(List<PushedFilter> terms) {
      return new PushedFilter(null, Op.OR, new ArrayList<>(terms));
    }

    public static PushedFilter and(List<PushedFilter> terms) {
      return new PushedFilter(null, Op.AND, new ArrayList<>(terms));
    }

    /** The nested terms of AND/OR. */
    public List<PushedFilter> terms() {
      return values.stream().map(PushedFilter.class::cast).toList();
    }

    /** The same term with every value shown as {@code ?}, for records that must keep no values (CWDI-499). */
    public PushedFilter withoutValues() {
      List<Object> v = new ArrayList<>();
      if (op == Op.AND || op == Op.OR) {
        for (PushedFilter t : terms()) v.add(t.withoutValues());
      } else {
        for (int i = 0; i < values.size(); i++) v.add(NO_VALUE);
      }
      return new PushedFilter(column, op, v);
    }

    /** Every column the term reads. */
    public List<String> columns() {
      if (op != Op.AND && op != Op.OR) return List.of(column);
      List<String> out = new ArrayList<>();
      for (PushedFilter t : terms()) for (String c : t.columns()) if (!out.contains(c)) out.add(c);
      return out;
    }

    PushedFilter resolve(List<Object> params) {
      List<Object> v = new ArrayList<>();
      for (Object o : values) {
        if (o instanceof PushedFilter f) v.add(f.resolve(params));
        else if (o instanceof Param p) v.add(params.get(p.index()));
        else v.add(o);
      }
      return new PushedFilter(column, op, v);
    }

    PushedFilter rename(Map<String, String> names) {
      if (op == Op.AND || op == Op.OR) {
        List<Object> v = new ArrayList<>();
        for (PushedFilter t : terms()) v.add(t.rename(names));
        return new PushedFilter(null, op, v);
      }
      return new PushedFilter(names.getOrDefault(column, column), op, values);
    }

    @Override
    public String toString() {
      if (op == Op.AND || op == Op.OR) {
        List<String> parts = terms().stream().map(t -> "(" + t + ")").toList();
        return String.join(" " + op + " ", parts);
      }
      String o = switch (op) {
        case EQ -> "=";
        case NE -> "<>";
        case LT -> "<";
        case LE -> "<=";
        case GT -> ">";
        case GE -> ">=";
        default -> op.name();
      };
      return column + " " + o + (values.isEmpty() ? ""
          : " " + (op == Op.IN ? values.stream().map(PushedFilter::show).toList() : show(values.get(0))));
    }

    /** A value as SQL writes it: text and dates in quotes, so a record can tell a value from a name. */
    private static String show(Object v) {
      return v instanceof CharSequence || v instanceof java.time.temporal.Temporal
          ? "'" + v.toString().replace("'", "''") + "'" : String.valueOf(v);
    }
  }

  /** Stands for a value a record leaves out. */
  private static final Object NO_VALUE = new Object() {
    @Override
    public String toString() {
      return "?";
    }
  };

  /** A reference to the n-th (0-based) bound parameter of the query. */
  public record Param(int index) {
    @Override
    public String toString() {
      return "?" + (index + 1);
    }
  }

  public ScanRequest withResolvedParams(List<Object> params) {
    List<PushedFilter> resolved = filters.stream().map(f -> f.resolve(params)).toList();
    Map<String, List<Object>> p = new LinkedHashMap<>();
    parameters.forEach((k, vs) -> p.put(k, vs.stream()
        .map(v -> v instanceof Param pr ? params.get(pr.index()) : v).toList()));
    return new ScanRequest(project, service, columns, resolved, limit, p);
  }

  public ScanRequest withLimit(Long newLimit) {
    return new ScanRequest(project, service, columns, filters, newLimit, parameters);
  }

  @Override
  public String toString() {
    return project + "." + service + " columns=" + columns + " filters=" + filters + " limit=" + limit
        + (parameters.isEmpty() ? "" : " parameters=" + parameters);
  }
}
