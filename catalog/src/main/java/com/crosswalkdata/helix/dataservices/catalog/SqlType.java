package com.crosswalkdata.helix.dataservices.catalog;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import java.util.Locale;

/**
 * A standard SQL type as Helix Data Services reports it, in the catalog and in results alike (design section 8.3).
 *
 * @param name      the standard type name
 * @param length    VARCHAR length, or null when unknown
 * @param precision DECIMAL precision or TIMESTAMP fractional-second digits, or null
 * @param scale     DECIMAL scale, or null
 */
public record SqlType(Name name, Integer length, Integer precision, Integer scale) {

  /** The SQL types a service column or parameter can have. */
  public enum Name {
    VARCHAR, BIGINT, INTEGER, SMALLINT, DOUBLE, DECIMAL, DATE, TIME, TIMESTAMP, TIMESTAMP_WITH_TIME_ZONE, BOOLEAN,
    VARBINARY
  }

  public static final int MAX_DECIMAL_PRECISION = 38;

  public SqlType {
    if (name == null) throw new IllegalArgumentException("type name is required");
    if (length != null && length < 1) throw new IllegalArgumentException("length must be positive");
    if (name == Name.DECIMAL) {
      if (precision == null || scale == null) throw new IllegalArgumentException("DECIMAL needs precision and scale");
      if (precision < 1 || precision > MAX_DECIMAL_PRECISION) {
        throw new IllegalArgumentException("DECIMAL precision must be 1 to " + MAX_DECIMAL_PRECISION);
      }
      if (scale < 0 || scale > precision) throw new IllegalArgumentException("DECIMAL scale must be 0 to precision");
    }
  }

  public static SqlType of(Name name) {
    return new SqlType(name, null, null, null);
  }

  public static SqlType varchar(Integer length) {
    return new SqlType(Name.VARCHAR, length, null, null);
  }

  public static SqlType decimal(int precision, int scale) {
    return new SqlType(Name.DECIMAL, null, precision, scale);
  }

  public static SqlType timestamp(int fractionalDigits) {
    return new SqlType(Name.TIMESTAMP, null, fractionalDigits, null);
  }

  /** The type as SQL text, for example {@code VARCHAR(20)}, {@code DECIMAL(12,2)}, {@code TIMESTAMP(9)}. */
  @JsonValue
  public String sql() {
    return switch (name) {
      case VARCHAR -> length == null ? "VARCHAR" : "VARCHAR(" + length + ")";
      case DECIMAL -> "DECIMAL(" + precision + "," + scale + ")";
      case TIMESTAMP -> precision == null ? "TIMESTAMP" : "TIMESTAMP(" + precision + ")";
      case TIMESTAMP_WITH_TIME_ZONE -> "TIMESTAMP WITH TIME ZONE";
      default -> name.name();
    };
  }

  /** Parses {@link #sql()} text back. */
  @JsonCreator
  public static SqlType parse(String text) {
    String t = text.trim().toUpperCase(Locale.ROOT).replaceAll("\\s+", " ");
    if (t.equals("TIMESTAMP WITH TIME ZONE")) return of(Name.TIMESTAMP_WITH_TIME_ZONE);
    int open = t.indexOf('(');
    String base = open < 0 ? t : t.substring(0, open).trim();
    String[] args = open < 0 ? new String[0] : t.substring(open + 1, t.lastIndexOf(')')).split(",");
    Name n;
    try {
      n = Name.valueOf(base);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("unknown SQL type: " + text);
    }
    return switch (n) {
      case VARCHAR -> varchar(args.length == 0 ? null : Integer.parseInt(args[0].trim()));
      case DECIMAL -> decimal(Integer.parseInt(args[0].trim()), Integer.parseInt(args[1].trim()));
      case TIMESTAMP -> args.length == 0 ? of(Name.TIMESTAMP) : timestamp(Integer.parseInt(args[0].trim()));
      default -> {
        if (args.length > 0) throw new IllegalArgumentException(n + " takes no arguments: " + text);
        yield of(n);
      }
    };
  }

  /** Smallest and largest value an integer type holds, for range checks of narrowed columns. */
  public long[] integerRange() {
    return switch (name) {
      case SMALLINT -> new long[] {Short.MIN_VALUE, Short.MAX_VALUE};
      case INTEGER -> new long[] {Integer.MIN_VALUE, Integer.MAX_VALUE};
      case BIGINT -> new long[] {Long.MIN_VALUE, Long.MAX_VALUE};
      default -> throw new IllegalStateException(name + " is not an integer type");
    };
  }

  @Override
  public String toString() {
    return sql();
  }
}
