package com.crosswalkdata.helix.dataservices.pushdown;

import java.util.Locale;

/**
 * How a source database writes quoted names and row limits. The worker picks one from the connection's database type
 * ({@link #forDatabaseType}); an unknown type gets {@link #ANSI}, which pushes no limit.
 */
public record SourceDialect(String name, String quoteOpen, String quoteClose, LimitStyle limitStyle) {

  public enum LimitStyle { LIMIT, FETCH_FIRST, TOP, NONE }

  public static final SourceDialect ANSI = new SourceDialect("ANSI", "\"", "\"", LimitStyle.NONE);
  public static final SourceDialect POSTGRESQL = new SourceDialect("PostgreSQL", "\"", "\"", LimitStyle.LIMIT);
  public static final SourceDialect MYSQL = new SourceDialect("MySQL", "`", "`", LimitStyle.LIMIT);
  public static final SourceDialect SQLSERVER = new SourceDialect("SQL Server", "[", "]", LimitStyle.TOP);
  public static final SourceDialect ORACLE = new SourceDialect("Oracle", "\"", "\"", LimitStyle.FETCH_FIRST);
  public static final SourceDialect H2 = new SourceDialect("H2", "\"", "\"", LimitStyle.LIMIT);
  public static final SourceDialect DUCKDB = new SourceDialect("DuckDB", "\"", "\"", LimitStyle.LIMIT);
  public static final SourceDialect DB2 = new SourceDialect("DB2", "\"", "\"", LimitStyle.FETCH_FIRST);
  public static final SourceDialect SNOWFLAKE = new SourceDialect("Snowflake", "\"", "\"", LimitStyle.LIMIT);
  public static final SourceDialect CLICKHOUSE = new SourceDialect("ClickHouse", "\"", "\"", LimitStyle.LIMIT);

  /** The dialect for a connection's database type name, for example {@code POSTGRESQL} or {@code MSSQLNATIVE}. */
  public static SourceDialect forDatabaseType(String type) {
    String t = type == null ? "" : type.toUpperCase(Locale.ROOT);
    if (t.contains("POSTGRES") || t.contains("REDSHIFT") || t.contains("GREENPLUM")) return POSTGRESQL;
    if (t.contains("MYSQL") || t.contains("MARIADB")) return MYSQL;
    if (t.contains("MSSQL") || t.contains("SQLSERVER")) return SQLSERVER;
    if (t.contains("ORACLE")) return ORACLE;
    if (t.equals("H2")) return H2;
    if (t.contains("DUCKDB")) return DUCKDB;
    if (t.contains("DB2")) return DB2;
    if (t.contains("SNOWFLAKE")) return SNOWFLAKE;
    if (t.contains("CLICKHOUSE")) return CLICKHOUSE;
    return ANSI;
  }

  public String quote(String identifier) {
    String q = identifier.replace(quoteClose, quoteClose + quoteClose);
    return quoteOpen + q + quoteClose;
  }
}
