package com.crosswalkdata.helix.jdbc;

import java.sql.Types;
import org.apache.arrow.flight.sql.FlightSqlColumnMetadata;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;

/**
 * JDBC types, SQL names, sizes and Java classes of Arrow fields, preferring what the server declared in the Flight
 * SQL column metadata (type name, precision, scale) over what the Arrow type alone says.
 */
final class ArrowJdbcTypes {

  private ArrowJdbcTypes() {}

  static int jdbcType(Field f) {
    ArrowType t = f.getType();
    return switch (t.getTypeID()) {
      case Int -> switch (((ArrowType.Int) t).getBitWidth()) {
        case 8 -> Types.TINYINT;
        case 16 -> Types.SMALLINT;
        case 32 -> Types.INTEGER;
        default -> Types.BIGINT;
      };
      case FloatingPoint -> ((ArrowType.FloatingPoint) t).getPrecision() == FloatingPointPrecision.SINGLE
          ? Types.REAL : Types.DOUBLE;
      case Decimal -> Types.DECIMAL;
      case Utf8, LargeUtf8, Utf8View -> Types.VARCHAR;
      case Binary, LargeBinary, BinaryView, FixedSizeBinary -> Types.VARBINARY;
      case Bool -> Types.BOOLEAN;
      case Date -> Types.DATE;
      case Time -> Types.TIME;
      case Timestamp -> ((ArrowType.Timestamp) t).getTimezone() == null ? Types.TIMESTAMP
          : Types.TIMESTAMP_WITH_TIMEZONE;
      case Null -> Types.NULL;
      case List, LargeList, FixedSizeList, ListView, LargeListView -> Types.ARRAY;
      case Struct -> Types.STRUCT;
      default -> Types.OTHER;
    };
  }

  /** A SQL name for the Arrow type, when the server declared none. */
  static String sqlName(Field f) {
    ArrowType t = f.getType();
    return switch (jdbcType(f)) {
      case Types.TINYINT -> "TINYINT";
      case Types.SMALLINT -> "SMALLINT";
      case Types.INTEGER -> "INTEGER";
      case Types.BIGINT -> "BIGINT";
      case Types.REAL -> "REAL";
      case Types.DOUBLE -> "DOUBLE";
      case Types.DECIMAL -> "DECIMAL(" + ((ArrowType.Decimal) t).getPrecision() + ", "
          + ((ArrowType.Decimal) t).getScale() + ")";
      case Types.VARCHAR -> "VARCHAR";
      case Types.VARBINARY -> "VARBINARY";
      case Types.BOOLEAN -> "BOOLEAN";
      case Types.DATE -> "DATE";
      case Types.TIME -> "TIME";
      case Types.TIMESTAMP -> "TIMESTAMP";
      case Types.TIMESTAMP_WITH_TIMEZONE -> "TIMESTAMP WITH TIME ZONE";
      case Types.NULL -> "NULL";
      default -> t.toString();
    };
  }

  /** Column size as JDBC defines it: digits for numbers, characters for text and times. */
  static int precision(Field f) {
    FlightSqlColumnMetadata md = new FlightSqlColumnMetadata(f.getMetadata());
    Integer declared = md.getPrecision();
    if (declared != null && declared > 0) return declared;
    ArrowType t = f.getType();
    return switch (jdbcType(f)) {
      case Types.TINYINT -> 3;
      case Types.SMALLINT -> 5;
      case Types.INTEGER -> 10;
      case Types.BIGINT -> 19;
      case Types.REAL -> 7;
      case Types.DOUBLE -> 15;
      case Types.DECIMAL -> ((ArrowType.Decimal) t).getPrecision();
      case Types.BOOLEAN -> 1;
      case Types.DATE -> 10;
      case Types.TIME -> 8 + fraction(((ArrowType.Time) t).getUnit());
      case Types.TIMESTAMP -> 19 + fraction(((ArrowType.Timestamp) t).getUnit());
      case Types.TIMESTAMP_WITH_TIMEZONE -> 25 + fraction(((ArrowType.Timestamp) t).getUnit());
      case Types.VARCHAR, Types.VARBINARY -> Integer.MAX_VALUE;
      default -> 0;
    };
  }

  private static int fraction(TimeUnit u) {
    return switch (u) {
      case SECOND -> 0;
      case MILLISECOND -> 4;
      case MICROSECOND -> 7;
      case NANOSECOND -> 10;
    };
  }

  static int scale(Field f) {
    FlightSqlColumnMetadata md = new FlightSqlColumnMetadata(f.getMetadata());
    Integer declared = md.getScale();
    if (declared != null && declared >= 0) return declared;
    ArrowType t = f.getType();
    return switch (t.getTypeID()) {
      case Decimal -> ((ArrowType.Decimal) t).getScale();
      case Time -> digits(((ArrowType.Time) t).getUnit());
      case Timestamp -> digits(((ArrowType.Timestamp) t).getUnit());
      default -> 0;
    };
  }

  private static int digits(TimeUnit u) {
    return switch (u) {
      case SECOND -> 0;
      case MILLISECOND -> 3;
      case MICROSECOND -> 6;
      case NANOSECOND -> 9;
    };
  }

  static boolean hasScale(Field f) {
    int t = jdbcType(f);
    return t == Types.DECIMAL || t == Types.TINYINT || t == Types.SMALLINT || t == Types.INTEGER
        || t == Types.BIGINT || t == Types.TIME || t == Types.TIMESTAMP || t == Types.TIMESTAMP_WITH_TIMEZONE;
  }

  static String className(Field f) {
    return switch (jdbcType(f)) {
      case Types.TINYINT -> Byte.class.getName();
      case Types.SMALLINT -> Short.class.getName();
      case Types.INTEGER -> Integer.class.getName();
      case Types.BIGINT -> Long.class.getName();
      case Types.REAL -> Float.class.getName();
      case Types.DOUBLE -> Double.class.getName();
      case Types.DECIMAL -> java.math.BigDecimal.class.getName();
      case Types.VARCHAR -> String.class.getName();
      case Types.VARBINARY -> byte[].class.getName();
      case Types.BOOLEAN -> Boolean.class.getName();
      case Types.DATE -> java.sql.Date.class.getName();
      case Types.TIME -> java.sql.Time.class.getName();
      case Types.TIMESTAMP -> java.sql.Timestamp.class.getName();
      case Types.TIMESTAMP_WITH_TIMEZONE -> java.time.OffsetDateTime.class.getName();
      default -> Object.class.getName();
    };
  }
}
