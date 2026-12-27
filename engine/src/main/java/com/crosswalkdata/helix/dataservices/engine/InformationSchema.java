package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.catalog.SqlType;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * A read-only {@code information_schema} with the standard {@code schemata}, {@code tables} and {@code columns} views
 * over the services the caller may see (CWDI-504: BI tools such as Power BI's ADBC connectors navigate with it).
 *
 * <p>The rows are made when the query is planned, for the caller's visibility and the catalog version the plan is
 * cached for, and go to the executor as constant rows inside the query: no scan, no pipeline run. The schema itself
 * is not listed in its own views nor in the Flight SQL metadata.
 */
final class InformationSchema extends AbstractSchema {
  static final String NAME = "information_schema";

  private final ServiceCatalog catalog;
  private final QueryContext ctx;
  private final String catalogName;
  private Map<String, Table> tables;

  InformationSchema(ServiceCatalog catalog, QueryContext ctx, String catalogName) {
    this.catalog = catalog;
    this.ctx = ctx;
    this.catalogName = catalogName;
  }

  @Override
  protected synchronized Map<String, Table> getTableMap() {
    if (tables == null) {
      List<ServiceDefinition> services = new ArrayList<>();
      for (ServiceCatalog.Entry e : catalog.list(null, null, ctx.visible())) services.add(e.definition());
      services.sort(Comparator.comparing((ServiceDefinition d) -> d.project().toLowerCase(Locale.ROOT))
          .thenComparing(d -> d.name().toLowerCase(Locale.ROOT)));
      tables = new LinkedHashMap<>();
      tables.put("schemata", schemata(services));
      tables.put("tables", tables(services));
      tables.put("columns", columns(services));
    }
    return tables;
  }

  private static final SqlTypeName TEXT = SqlTypeName.VARCHAR;
  private static final SqlTypeName NUMBER = SqlTypeName.INTEGER;

  private MetadataTable schemata(List<ServiceDefinition> services) {
    Set<String> projects = new LinkedHashSet<>();
    for (ServiceDefinition d : services) projects.add(d.project());
    List<Object[]> rows = new ArrayList<>();
    for (String p : projects) rows.add(new Object[] {catalogName, p, null});
    return new MetadataTable("schemata", List.of(col("catalog_name", TEXT, false), col("schema_name", TEXT, false),
        col("schema_owner", TEXT, true)), rows);
  }

  private MetadataTable tables(List<ServiceDefinition> services) {
    List<Object[]> rows = new ArrayList<>();
    for (ServiceDefinition d : services) {
      rows.add(new Object[] {catalogName, d.project(), d.name(), "VIEW", d.description()});
    }
    return new MetadataTable("tables", List.of(col("table_catalog", TEXT, false), col("table_schema", TEXT, false),
        col("table_name", TEXT, false), col("table_type", TEXT, false), col("table_comment", TEXT, true)), rows);
  }

  private MetadataTable columns(List<ServiceDefinition> services) {
    List<Object[]> rows = new ArrayList<>();
    for (ServiceDefinition d : services) {
      int position = 0;
      for (ServiceDefinition.Column c : d.columns()) {
        SqlType t = c.type();
        Integer chars = t.name() == SqlType.Name.VARCHAR ? t.length() : null;
        Integer precision = switch (t.name()) {
          case BIGINT -> 19;
          case INTEGER -> 10;
          case SMALLINT -> 5;
          case DOUBLE -> 15;
          case DECIMAL -> t.precision();
          default -> null;
        };
        Integer scale = switch (t.name()) {
          case BIGINT, INTEGER, SMALLINT -> 0;
          case DECIMAL -> t.scale();
          default -> null;
        };
        Integer datetime = switch (t.name()) {
          case DATE -> 0;
          case TIME, TIMESTAMP_WITH_TIME_ZONE -> 6;
          case TIMESTAMP -> t.precision() == null ? 3 : t.precision();
          default -> null;
        };
        rows.add(new Object[] {catalogName, d.project(), d.name(), c.name(), ++position, null,
            c.nullable() ? "YES" : "NO", dataType(t), chars, precision, scale, datetime});
      }
    }
    return new MetadataTable("columns", List.of(col("table_catalog", TEXT, false), col("table_schema", TEXT, false),
        col("table_name", TEXT, false), col("column_name", TEXT, false), col("ordinal_position", NUMBER, false),
        col("column_default", TEXT, true), col("is_nullable", TEXT, false), col("data_type", TEXT, false),
        col("character_maximum_length", NUMBER, true), col("numeric_precision", NUMBER, true),
        col("numeric_scale", NUMBER, true), col("datetime_precision", NUMBER, true)), rows);
  }

  /** The SQL type name without its size: the size is in the other columns, as the standard has it. */
  static String dataType(SqlType t) {
    return switch (t.name()) {
      case TIMESTAMP_WITH_TIME_ZONE -> "TIMESTAMP WITH TIME ZONE";
      default -> t.name().name();
    };
  }

  record Col(String name, SqlTypeName type, boolean nullable) {}

  static Col col(String name, SqlTypeName type, boolean nullable) {
    return new Col(name, type, nullable);
  }

  /** One view: its columns and its rows, fixed when the query is planned. */
  static final class MetadataTable extends AbstractTable {
    final String name;
    final List<Col> columns;
    final List<Object[]> rows;

    MetadataTable(String name, List<Col> columns, List<Object[]> rows) {
      this.name = name;
      this.columns = columns;
      this.rows = rows;
    }

    /** The name of the constant relation inside the executed query. */
    String relation() {
      return "hds_meta_" + name;
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory tf) {
      RelDataTypeFactory.Builder b = tf.builder();
      for (Col c : columns) {
        b.add(c.name(), tf.createTypeWithNullability(tf.createSqlType(c.type()), c.nullable()));
      }
      return b.build();
    }

    /** {@code hds_meta_x(a, b) AS (VALUES (...), ...)}, every value typed, for a WITH clause. */
    String cte() {
      StringBuilder b = new StringBuilder(relation()).append('(');
      for (int i = 0; i < columns.size(); i++) b.append(i == 0 ? "" : ", ").append('"').append(columns.get(i).name())
          .append('"');
      b.append(") AS (");
      if (rows.isEmpty()) {
        b.append("SELECT ");
        for (int i = 0; i < columns.size(); i++) b.append(i == 0 ? "" : ", ").append(typedNull(columns.get(i)));
        b.append(" WHERE false");
      } else {
        b.append("VALUES ");
        for (int r = 0; r < rows.size(); r++) {
          b.append(r == 0 ? "(" : ", (");
          Object[] row = rows.get(r);
          for (int i = 0; i < columns.size(); i++) {
            if (i > 0) b.append(", ");
            Object v = row[i];
            if (v == null) b.append(typedNull(columns.get(i)));
            else if (v instanceof Number n) b.append("CAST(").append(n.longValue()).append(" AS INTEGER)");
            else b.append("CAST('").append(v.toString().replace("'", "''")).append("' AS VARCHAR)");
          }
          b.append(')');
        }
      }
      return b.append(')').toString();
    }

    private static String typedNull(Col c) {
      return "CAST(NULL AS " + (c.type() == SqlTypeName.INTEGER ? "INTEGER" : "VARCHAR") + ")";
    }
  }

  /** The WITH clause for the metadata views a query uses, after any other common table expressions. */
  static List<String> ctes(Collection<MetadataTable> used) {
    List<String> out = new ArrayList<>();
    for (MetadataTable t : used) out.add(t.cte());
    return out;
  }
}
