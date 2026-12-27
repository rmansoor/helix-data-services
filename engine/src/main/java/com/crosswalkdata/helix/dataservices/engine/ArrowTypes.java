package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.catalog.SqlType;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * The one mapping between catalog SQL types, Calcite types, DuckDB types and Arrow types. Sources send
 * {@link #sourceField}; results are cast by the planner to {@link #duckType} and arrive as {@link #resultType}.
 */
public final class ArrowTypes {
  private ArrowTypes() {}

  /** The Arrow field a source must send for a service column. */
  public static Field sourceField(ServiceDefinition.Column c) {
    return new Field(c.name(), new FieldType(c.nullable(), sourceType(c.type()), null), null);
  }

  public static Schema sourceSchema(ServiceDefinition d, List<String> columns) {
    List<Field> out = new ArrayList<>();
    for (ServiceDefinition.Column c : d.columns()) if (columns.contains(c.name())) out.add(sourceField(c));
    return new Schema(out);
  }

  public static ArrowType sourceType(SqlType t) {
    return switch (t.name()) {
      case VARCHAR -> ArrowType.Utf8.INSTANCE;
      case BIGINT -> new ArrowType.Int(64, true);
      case INTEGER -> new ArrowType.Int(32, true);
      case SMALLINT -> new ArrowType.Int(16, true);
      case DOUBLE -> new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
      case DECIMAL -> new ArrowType.Decimal(t.precision(), t.scale(), 128);
      case DATE -> new ArrowType.Date(DateUnit.DAY);
      case TIME -> new ArrowType.Time(TimeUnit.MICROSECOND, 64);
      case TIMESTAMP -> new ArrowType.Timestamp(t.precision() != null && t.precision() > 6 ? TimeUnit.NANOSECOND
          : t.precision() != null && t.precision() > 3 ? TimeUnit.MICROSECOND : TimeUnit.MILLISECOND, null);
      case TIMESTAMP_WITH_TIME_ZONE -> new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC");
      case BOOLEAN -> ArrowType.Bool.INSTANCE;
      case VARBINARY -> ArrowType.Binary.INSTANCE;
    };
  }

  /** The Calcite type of a service column. */
  public static RelDataType relType(RelDataTypeFactory tf, SqlType t, boolean nullable) {
    RelDataType r = switch (t.name()) {
      case VARCHAR -> t.length() == null ? tf.createSqlType(SqlTypeName.VARCHAR)
          : tf.createSqlType(SqlTypeName.VARCHAR, t.length());
      case BIGINT -> tf.createSqlType(SqlTypeName.BIGINT);
      case INTEGER -> tf.createSqlType(SqlTypeName.INTEGER);
      case SMALLINT -> tf.createSqlType(SqlTypeName.SMALLINT);
      case DOUBLE -> tf.createSqlType(SqlTypeName.DOUBLE);
      case DECIMAL -> tf.createSqlType(SqlTypeName.DECIMAL, t.precision(), t.scale());
      case DATE -> tf.createSqlType(SqlTypeName.DATE);
      case TIME -> tf.createSqlType(SqlTypeName.TIME, 6);
      case TIMESTAMP -> tf.createSqlType(SqlTypeName.TIMESTAMP, t.precision() == null ? 3 : t.precision());
      case TIMESTAMP_WITH_TIME_ZONE -> tf.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 6);
      case BOOLEAN -> tf.createSqlType(SqlTypeName.BOOLEAN);
      case VARBINARY -> tf.createSqlType(SqlTypeName.VARBINARY);
    };
    return tf.createTypeWithNullability(r, nullable);
  }

  /** The DuckDB type a result column is cast to, so results always have the type the planner reported. */
  public static String duckType(RelDataType t) {
    return switch (t.getSqlTypeName()) {
      case BIGINT -> "BIGINT";
      case INTEGER -> "INTEGER";
      case SMALLINT -> "SMALLINT";
      case TINYINT -> "TINYINT";
      case DOUBLE, FLOAT -> "DOUBLE";
      case REAL -> "FLOAT";
      case DECIMAL -> "DECIMAL(" + t.getPrecision() + "," + t.getScale() + ")";
      case CHAR, VARCHAR -> "VARCHAR";
      case BOOLEAN -> "BOOLEAN";
      case DATE -> "DATE";
      case TIME -> "TIME";
      case TIMESTAMP -> t.getPrecision() > 6 ? "TIMESTAMP_NS" : "TIMESTAMP";
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> "TIMESTAMPTZ";
      case BINARY, VARBINARY -> "BLOB";
      case NULL -> "INTEGER";
      default -> throw new EngineException("HDS-SQL-VALIDATE", "the result type " + t + " is not supported");
    };
  }

  /** The Arrow type a result column arrives as. */
  public static ArrowType resultType(RelDataType t) {
    return switch (t.getSqlTypeName()) {
      case BIGINT -> new ArrowType.Int(64, true);
      case INTEGER, NULL -> new ArrowType.Int(32, true);
      case SMALLINT -> new ArrowType.Int(16, true);
      case TINYINT -> new ArrowType.Int(8, true);
      case DOUBLE, FLOAT -> new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
      case REAL -> new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
      case DECIMAL -> new ArrowType.Decimal(t.getPrecision(), t.getScale(), 128);
      case CHAR, VARCHAR -> ArrowType.Utf8.INSTANCE;
      case BOOLEAN -> ArrowType.Bool.INSTANCE;
      case DATE -> new ArrowType.Date(DateUnit.DAY);
      case TIME -> new ArrowType.Time(TimeUnit.MICROSECOND, 64);
      case TIMESTAMP -> new ArrowType.Timestamp(t.getPrecision() > 6 ? TimeUnit.NANOSECOND : TimeUnit.MICROSECOND, null);
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC");
      case BINARY, VARBINARY -> ArrowType.Binary.INSTANCE;
      default -> throw new EngineException("HDS-SQL-VALIDATE", "the result type " + t + " is not supported");
    };
  }

  /** The Arrow schema of a result row type (names, nullability and types; Flight SQL adds its metadata). */
  public static Schema resultSchema(RelDataType rowType) {
    List<Field> fields = new ArrayList<>();
    for (RelDataTypeField f : rowType.getFieldList()) {
      fields.add(new Field(f.getName(), new FieldType(f.getType().isNullable(), resultType(f.getType()), null), null));
    }
    return new Schema(fields);
  }
}
