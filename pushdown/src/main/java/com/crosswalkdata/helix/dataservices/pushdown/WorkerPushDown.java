package com.crosswalkdata.helix.dataservices.pushdown;

import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.catalog.SqlType;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * What a worker applies to the pipeline's source for one scan (design 5.4), decided from the published definition and
 * the scan request. The query engine always re-applies the whole query, so anything not pushed only costs speed.
 */
public final class WorkerPushDown {
  private WorkerPushDown() {}

  /**
   * What to read from the source step.
   *
   * @param step       the source step
   * @param kind       its kind (TABLE_INPUT, CONNECTOR_INPUT or MONGODB_INPUT)
   * @param columns    source fields to read, in source order where known
   * @param filters    filters on source fields
   * @param limit      a row limit, or null
   * @param fieldTypes the SQL type of each filtered source field (for typed bind values)
   * @param stopAfter  the query's LIMIT, for the worker to stop at the service step once it applied every filter
   *                   (CWDI-511), or null; set when every filter of the scan goes to the source
   */
  public record SourceRead(String step, StepKind kind, List<String> columns, List<ScanRequest.PushedFilter> filters,
                           Long limit, Map<String, SqlType> fieldTypes, Long stopAfter) {
    public SourceRead(String step, StepKind kind, List<String> columns, List<ScanRequest.PushedFilter> filters,
                      Long limit, Map<String, SqlType> fieldTypes) {
      this(step, kind, columns, filters, limit, fieldTypes, null);
    }
  }

  /**
   * The plan for one scan.
   *
   * @param read            what to read from the source, or null when nothing is pushed
   * @param parameterValues pipeline parameter values for the run, as text
   * @param notPushed       each part of the request that was not pushed, with the reason
   */
  public record Plan(SourceRead read, Map<String, String> parameterValues, List<String> notPushed) {}

  public static Plan plan(ServiceDefinition d, ScanRequest scan) {
    List<String> notPushed = new ArrayList<>();
    Map<String, String> params = parameterValues(d, scan);
    if (d.sources().size() != 1) {
      notPushed.add(d.sources().isEmpty() ? "the service has no push-down plan" : "the service has several sources");
      return new Plan(null, params, notPushed);
    }
    ServiceDefinition.SourcePlan src = d.sources().get(0);
    StepKind kind;
    try {
      kind = StepKind.valueOf(src.kind());
    } catch (IllegalArgumentException e) {
      kind = StepKind.OTHER;
    }
    if (!kind.isSource() || !kind.isPushable()) {
      notPushed.add("source step " + src.step() + " takes no push-down");
      return new Plan(null, params, notPushed);
    }
    Map<String, String> toSource = new HashMap<>();
    Map<String, SqlType> types = new HashMap<>();
    Map<String, ServiceDefinition.Column> cols = new HashMap<>();
    for (ServiceDefinition.Column c : d.columns()) cols.put(c.name(), c);
    for (ServiceDefinition.Lineage l : d.lineage()) {
      if (l.transparent() && src.step().equals(l.sourceStep()) && l.sourceField() != null) {
        toSource.put(l.column(), l.sourceField());
        if (cols.containsKey(l.column())) types.put(l.sourceField(), cols.get(l.column()).type());
      }
    }

    // projection: requested transparent columns, plus every field the steps on the way read
    Set<String> read = new LinkedHashSet<>();
    boolean allColumnsKnown = true;
    for (String c : scan.columns()) {
      String s = toSource.get(c);
      if (s != null) read.add(s);
      else allColumnsKnown = false; // computed from fields the steps read themselves (in requiredFields)
    }
    read.addAll(src.requiredFields());
    if (!allColumnsKnown && src.requiredFields().isEmpty()) {
      notPushed.add("columns: a requested column has no source field and no recorded inputs");
      read = null;
    }

    List<ScanRequest.PushedFilter> filters = new ArrayList<>();
    for (ScanRequest.PushedFilter f : scan.filters()) {
      if (toSource.keySet().containsAll(f.columns())) filters.add(f.rename(toSource));
      else notPushed.add(f + " (column is not passed unchanged from the source)");
    }
    Long limit = null;
    Long stopAfter = null;
    if (scan.limit() != null) {
      boolean allFilters = filters.size() == scan.filters().size();
      if (!allFilters) notPushed.add("LIMIT (a filter is not pushed)");
      else if (kind == StepKind.MONGODB_INPUT) {
        // CWDI-525: the step has no row limit, and its pushed filters are wider than the query's, so neither the
        // source nor the service step may stop early once a filter is pushed
        notPushed.add("LIMIT (a MongoDB input has no row limit, and its filters are written wider than the query)");
      } else if (!src.rowForRow()) {
        // Every row that reaches the service step meets the pushed filters, whatever the steps on the way drop: the
        // worker stops there after LIMIT rows once it wrote every filter (with no filter at all the scan's own limit
        // does the same).
        notPushed.add("LIMIT into the source (a step between the source and the service step drops rows): the "
            + "scan stops at the service step instead");
        if (!scan.filters().isEmpty()) stopAfter = scan.limit();
      } else limit = scan.limit();
    }
    return new Plan(new SourceRead(src.step(), kind, read == null ? null : new ArrayList<>(read), filters, limit,
        types, stopAfter), params, notPushed);
  }

  /**
   * Pipeline parameter values for the run: service parameter defaults, then values from column-to-parameter mappings.
   * Each value is checked against the type of its column; a value that does not fit is refused, never passed on.
   */
  static Map<String, String> parameterValues(ServiceDefinition d, ScanRequest scan) {
    Map<String, String> out = new LinkedHashMap<>();
    for (ServiceDefinition.Parameter p : d.parameters()) {
      if (p.defaultValue() != null) out.put(p.pipelineParameter(), p.defaultValue());
    }
    Map<String, SqlType> byParam = new HashMap<>();
    for (ServiceDefinition.ColumnParameter cp : d.columnParameters()) {
      for (ServiceDefinition.Column c : d.columns()) {
        if (c.name().equals(cp.column())) byParam.put(cp.pipelineParameter(), c.type());
      }
    }
    for (ServiceDefinition.Parameter p : d.parameters()) byParam.putIfAbsent(p.pipelineParameter(), p.type());
    scan.parameters().forEach((name, values) -> {
      SqlType t = byParam.get(name);
      if (t == null) throw new IllegalArgumentException("HDS-PARAMETERS: " + name + " is not a parameter of the service");
      List<String> text = new ArrayList<>();
      for (Object v : values) text.add(text(t, v, name));
      out.put(name, String.join(",", text));
    });
    return out;
  }

  /** CWDI-622: whether a value of this SQL type can be passed to a pipeline parameter (see {@link #text}). */
  public static boolean settable(SqlType t) {
    return switch (t.name()) {
      case VARCHAR, BIGINT, INTEGER, SMALLINT, DOUBLE, DECIMAL, DATE, BOOLEAN -> true;
      default -> false;
    };
  }

  /**
   * CWDI-622: checks a service parameter's default, as the author typed it, against its type. BOOLEAN takes true,
   * false, Y or N.
   *
   * @throws IllegalArgumentException "HDS-PARAMETERS: ..." when it does not fit
   */
  public static void checkDefault(SqlType t, String value, String name) {
    Object v = value;
    if (t.name() == SqlType.Name.BOOLEAN) {
      String u = value.trim().toUpperCase(Locale.ROOT);
      if (u.equals("TRUE") || u.equals("Y")) v = Boolean.TRUE;
      else if (u.equals("FALSE") || u.equals("N")) v = Boolean.FALSE;
    }
    text(t, v, name);
  }

  static String text(SqlType t, Object v, String name) {
    if (v == null) throw new IllegalArgumentException("HDS-PARAMETERS: " + name + " cannot be NULL");
    try {
      return switch (t.name()) {
        case VARCHAR -> {
          if (!(v instanceof String s)) throw new IllegalArgumentException();
          if (t.length() != null && s.length() > t.length()) throw new IllegalArgumentException();
          yield s;
        }
        case BIGINT, INTEGER, SMALLINT -> {
          long l = v instanceof BigDecimal b ? b.longValueExact()
              : v instanceof Number n ? n.longValue() : Long.parseLong(v.toString());
          long[] r = t.integerRange();
          if (l < r[0] || l > r[1]) throw new IllegalArgumentException();
          yield Long.toString(l);
        }
        case DOUBLE, DECIMAL -> new BigDecimal(v.toString()).toPlainString();
        case DATE -> v instanceof Integer days ? LocalDate.ofEpochDay(days).toString() : LocalDate.parse(v.toString())
            .toString();
        case BOOLEAN -> {
          if (!(v instanceof Boolean)) throw new IllegalArgumentException();
          yield v.toString().toUpperCase(Locale.ROOT).equals("TRUE") ? "Y" : "N";
        }
        default -> throw new IllegalArgumentException();
      };
    } catch (RuntimeException e) {
      throw new IllegalArgumentException("HDS-PARAMETERS: the value for " + name + " does not fit " + t.sql());
    }
  }
}
