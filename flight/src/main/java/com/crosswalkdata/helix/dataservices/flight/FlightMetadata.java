package com.crosswalkdata.helix.dataservices.flight;

import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.engine.ArrowTypes;
import com.crosswalkdata.helix.dataservices.engine.HelixTypeSystem;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.flight.sql.FlightSqlColumnMetadata;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;

/** Arrow schemas with Flight SQL column metadata, the type list, and rows for metadata results. */
final class FlightMetadata {
  static final RelDataTypeFactory TYPES = new JavaTypeFactoryImpl(HelixTypeSystem.INSTANCE);

  private FlightMetadata() {}

  /** A result schema with column metadata (type name, precision, scale, read-only) for JDBC/ODBC result metadata. */
  static Schema withColumnMetadata(Schema arrow, RelDataType rowType, String catalog, String schema, String table) {
    List<Field> out = new ArrayList<>();
    List<RelDataTypeField> rel = rowType == null ? List.of() : rowType.getFieldList();
    for (int i = 0; i < arrow.getFields().size(); i++) {
      Field f = arrow.getFields().get(i);
      FlightSqlColumnMetadata.Builder md = new FlightSqlColumnMetadata.Builder()
          .isReadOnly(true).isSearchable(true).isAutoIncrement(false).isCaseSensitive(false);
      if (i < rel.size()) {
        RelDataType t = rel.get(i).getType();
        md.typeName(typeName(t));
        if (t.getPrecision() != RelDataType.PRECISION_NOT_SPECIFIED && t.getPrecision() > 0) md.precision(t.getPrecision());
        if (t.getScale() != RelDataType.SCALE_NOT_SPECIFIED) md.scale(t.getScale());
      }
      if (catalog != null) md.catalogName(catalog).schemaName(schema).tableName(table);
      Map<String, String> meta = new LinkedHashMap<>(md.build().getMetadataMap());
      out.add(new Field(f.getName(), new FieldType(f.isNullable(), f.getType(), null, meta), f.getChildren()));
    }
    return new Schema(out);
  }

  /** The schema of a service as GetTables reports it: the same types a {@code SELECT *} returns. */
  static Schema serviceSchema(ServiceDefinition d, String catalog) {
    List<RelDataType> types = new ArrayList<>();
    List<String> names = new ArrayList<>();
    for (ServiceDefinition.Column c : d.columns()) {
      types.add(ArrowTypes.relType(TYPES, c.type(), c.nullable()));
      names.add(c.name());
    }
    RelDataType row = TYPES.createStructType(types, names);
    return withColumnMetadata(ArrowTypes.resultSchema(row), row, catalog, d.project(), d.name());
  }

  static String typeName(RelDataType t) {
    return switch (t.getSqlTypeName()) {
      case CHAR, VARCHAR -> "VARCHAR";
      case BINARY, VARBINARY -> "VARBINARY";
      case FLOAT -> "DOUBLE";
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> "TIMESTAMP WITH TIME ZONE";
      case NULL -> "INTEGER";
      default -> t.getSqlTypeName().getName();
    };
  }

  /** One row of GetXdbcTypeInfo per type a service column or parameter can have, ordered by JDBC type code. */
  static List<Map<String, Object>> typeInfo() {
    List<Map<String, Object>> rows = new ArrayList<>();
    rows.add(type("VARBINARY", Types.VARBINARY, null, "X'", "'", false, 3, null));
    rows.add(type("BIGINT", Types.BIGINT, 19, null, null, false, 2, 10));
    rows.add(type("DECIMAL", Types.DECIMAL, 38, null, null, true, 2, 10));
    rows.add(type("INTEGER", Types.INTEGER, 10, null, null, false, 2, 10));
    rows.add(type("SMALLINT", Types.SMALLINT, 5, null, null, false, 2, 10));
    rows.add(type("DOUBLE", Types.DOUBLE, 15, null, null, false, 2, 2));
    rows.add(type("VARCHAR", Types.VARCHAR, Integer.MAX_VALUE, "'", "'", true, 3, null));
    rows.add(type("BOOLEAN", Types.BOOLEAN, 1, null, null, false, 2, null));
    Map<String, Object> date = type("DATE", Types.DATE, 10, "DATE '", "'", false, 2, null);
    date.put("sql_data_type", 9);
    date.put("datetime_subcode", 1);
    rows.add(date);
    Map<String, Object> time = type("TIME", Types.TIME, 15, "TIME '", "'", false, 2, null);
    time.put("sql_data_type", 9);
    time.put("datetime_subcode", 2);
    rows.add(time);
    Map<String, Object> ts = type("TIMESTAMP", Types.TIMESTAMP, 29, "TIMESTAMP '", "'", false, 2, null);
    ts.put("sql_data_type", 9);
    ts.put("datetime_subcode", 3);
    ts.put("maximum_scale", 9);
    rows.add(ts);
    Map<String, Object> tz = type("TIMESTAMP WITH TIME ZONE", Types.TIMESTAMP_WITH_TIMEZONE, 35, "TIMESTAMP '", "'",
        false, 2, null);
    tz.put("sql_data_type", 9);
    tz.put("datetime_subcode", 3);
    rows.add(tz);
    rows.sort((a, b) -> Integer.compare((Integer) a.get("data_type"), (Integer) b.get("data_type")));
    return rows;
  }

  private static Map<String, Object> type(String name, int jdbc, Integer size, String prefix, String suffix,
                                          boolean params, int searchable, Integer radix) {
    Map<String, Object> r = new LinkedHashMap<>();
    r.put("type_name", name);
    r.put("data_type", jdbc);
    r.put("column_size", size);
    r.put("literal_prefix", prefix);
    r.put("literal_suffix", suffix);
    r.put("nullable", 1);
    r.put("case_sensitive", name.equals("VARCHAR"));
    r.put("searchable", searchable == 3 ? 3 : 2);
    r.put("unsigned_attribute", radix == null ? null : false);
    r.put("fixed_prec_scale", name.equals("DECIMAL"));
    r.put("auto_increment", radix == null ? null : false);
    r.put("local_type_name", name);
    r.put("minimum_scale", name.equals("DECIMAL") ? 0 : null);
    r.put("maximum_scale", name.equals("DECIMAL") ? 38 : null);
    r.put("sql_data_type", jdbc);
    r.put("num_prec_radix", radix);
    return r;
  }

  /**
   * Writes rows into a metadata result. Columns are matched by name; strings, ints, booleans and byte arrays are
   * supported, anything missing stays null.
   */
  static void fill(VectorSchemaRoot root, List<Map<String, Object>> rows) {
    root.allocateNew();
    for (int r = 0; r < rows.size(); r++) {
      for (FieldVector v : root.getFieldVectors()) {
        Object o = rows.get(r).get(v.getName());
        if (o == null) {
          if (v instanceof org.apache.arrow.vector.BaseFixedWidthVector fw) fw.setNull(r);
          else if (v instanceof org.apache.arrow.vector.BaseVariableWidthVector vw) vw.setNull(r);
          continue;
        }
        switch (v) {
          case VarCharVector s -> s.setSafe(r, o.toString().getBytes(StandardCharsets.UTF_8));
          case VarBinaryVector b -> b.setSafe(r, (byte[]) o);
          case IntVector i -> i.setSafe(r, ((Number) o).intValue());
          case BitVector b -> b.setSafe(r, ((Boolean) o) ? 1 : 0);
          default -> throw new IllegalStateException("metadata column " + v.getName() + " of " + v.getField()
              .getType() + " is not supported");
        }
      }
    }
    root.setRowCount(rows.size());
  }
}
