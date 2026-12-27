package com.crosswalkdata.helix.dataservices.pushdown;

import com.crosswalkdata.helix.dataservices.catalog.SqlType;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/**
 * Wraps a Table input step's SQL with the pushed columns, filters and limit (design 5.4):
 * {@code SELECT <cols> FROM (<author's SQL>) hds_src WHERE <filters> [limit]}. Values are JDBC bind parameters; the
 * author's SQL needs no placeholder and is never edited inside.
 */
public final class TableInputSql {
  private TableInputSql() {}

  /** The SQL to run and its bind values (String, Long, BigDecimal, Boolean, java.sql.Date), in order. */
  public record Wrapped(String sql, List<Object> binds, boolean limitPushed) {}

  public static Wrapped wrap(String authorSql, SourceDialect dialect, WorkerPushDown.SourceRead read) {
    String inner = authorSql.strip();
    while (inner.endsWith(";")) inner = inner.substring(0, inner.length() - 1).strip();
    List<Object> binds = new ArrayList<>();
    StringBuilder where = new StringBuilder();
    for (ScanRequest.PushedFilter f : read.filters()) {
      if (!where.isEmpty()) where.append(" AND ");
      where.append(term(f, dialect, read, binds));
    }
    boolean limit = read.limit() != null && dialect.limitStyle() != SourceDialect.LimitStyle.NONE;
    StringBuilder sql = new StringBuilder("SELECT ");
    if (limit && dialect.limitStyle() == SourceDialect.LimitStyle.TOP) sql.append("TOP ").append(read.limit()).append(' ');
    if (read.columns() == null || read.columns().isEmpty()) {
      sql.append(read.columns() == null ? "*" : "1 AS hds_one");
    } else {
      for (int i = 0; i < read.columns().size(); i++) {
        if (i > 0) sql.append(", ");
        sql.append(dialect.quote(read.columns().get(i)));
      }
    }
    sql.append(" FROM (\n").append(inner).append("\n) hds_src");
    if (!where.isEmpty()) sql.append(" WHERE ").append(where);
    if (limit && dialect.limitStyle() == SourceDialect.LimitStyle.LIMIT) sql.append(" LIMIT ").append(read.limit());
    if (limit && dialect.limitStyle() == SourceDialect.LimitStyle.FETCH_FIRST) {
      sql.append(" FETCH FIRST ").append(read.limit()).append(" ROWS ONLY");
    }
    return new Wrapped(sql.toString(), binds, limit);
  }

  private static final String NEVER = "1 = 0";

  private static String term(ScanRequest.PushedFilter f, SourceDialect d, WorkerPushDown.SourceRead read,
                             List<Object> binds) {
    switch (f.op()) {
      case AND, OR -> {
        List<String> parts = new ArrayList<>();
        for (ScanRequest.PushedFilter t : f.terms()) parts.add(term(t, d, read, binds));
        return "(" + String.join(" " + f.op().name() + " ", parts) + ")";
      }
      case IS_NULL -> {
        return d.quote(f.column()) + " IS NULL";
      }
      case IS_NOT_NULL -> {
        return d.quote(f.column()) + " IS NOT NULL";
      }
      case IN -> {
        List<String> marks = new ArrayList<>();
        for (Object v : f.values()) {
          if (v == null) continue; // x IN (NULL) is never true
          marks.add("?");
          binds.add(bind(v, read.fieldTypes().get(f.column())));
        }
        return marks.isEmpty() ? NEVER : d.quote(f.column()) + " IN (" + String.join(", ", marks) + ")";
      }
      case LIKE_PREFIX -> {
        String p = (String) f.values().get(0);
        binds.add(p.replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%");
        return d.quote(f.column()) + " LIKE ? ESCAPE '!'";
      }
      default -> {
        Object v = f.values().get(0);
        if (v == null) return NEVER; // a comparison with NULL is never true
        binds.add(bind(v, read.fieldTypes().get(f.column())));
        String op = switch (f.op()) {
          case EQ -> "=";
          case NE -> "<>";
          case LT -> "<";
          case LE -> "<=";
          case GT -> ">";
          default -> ">=";
        };
        return d.quote(f.column()) + " " + op + " ?";
      }
    }
  }

  static Object bind(Object v, SqlType type) {
    if (type != null && type.name() == SqlType.Name.DATE && v instanceof Integer days) {
      return java.sql.Date.valueOf(LocalDate.ofEpochDay(days));
    }
    if (v instanceof Integer i) return i.longValue();
    if (v instanceof Double x) return BigDecimal.valueOf(x);
    return v;
  }
}
