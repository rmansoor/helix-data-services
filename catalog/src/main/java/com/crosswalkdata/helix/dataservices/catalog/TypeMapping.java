package com.crosswalkdata.helix.dataservices.catalog;

import java.util.List;

/**
 * Maps pipeline field types to SQL types (design section 8.3). The author may narrow some types at publish; anything
 * else is refused.
 */
public final class TypeMapping {
  private TypeMapping() {}

  /** Narrowings an author may declare at publish. */
  public enum Declared { INTEGER, SMALLINT, DATE, TIME, TIMESTAMP_WITH_TIME_ZONE }

  /**
   * A mapped type, with publish warnings. A BigNumber maps to {@code DECIMAL(length, precision)}, or
   * {@code DECIMAL(38, precision)} when its length is unknown, and to {@code DOUBLE} when its precision (the scale) is
   * unknown (CWDI-658).
   */
  public record Mapped(SqlType type, List<String> warnings) {}

  public static Mapped map(PipelineField f) {
    return map(f, null);
  }

  public static Mapped map(PipelineField f, Declared declared) {
    String col = f.name();
    SqlType t = switch (f.type()) {
      case STRING, INTERNET_ADDRESS -> SqlType.varchar(f.type() == PipelineField.PipelineFieldType.STRING
          && f.hasLength() ? f.length() : null);
      case INTEGER -> SqlType.of(SqlType.Name.BIGINT);
      case NUMBER -> SqlType.of(SqlType.Name.DOUBLE);
      case BIGNUMBER -> null; // below
      case DATE -> SqlType.of(SqlType.Name.TIMESTAMP);
      case TIMESTAMP -> SqlType.timestamp(9);
      case BOOLEAN -> SqlType.of(SqlType.Name.BOOLEAN);
      case BINARY -> SqlType.of(SqlType.Name.VARBINARY);
    };
    List<String> warnings = new java.util.ArrayList<>();
    if (f.type() == PipelineField.PipelineFieldType.BIGNUMBER && !f.hasPrecision()) {
      // CWDI-658: no scale to declare. A DECIMAL with a guessed scale refuses every value with more decimals (the
      // worker never rounds), so the query fails; DOUBLE takes any value, approximately.
      warnings.add(col + ": the number's scale is unknown; DOUBLE is used, so values are approximate. For an exact "
          + "DECIMAL, give the field a precision (decimal places) in the pipeline");
      t = SqlType.of(SqlType.Name.DOUBLE);
    } else if (f.type() == PipelineField.PipelineFieldType.BIGNUMBER) {
      int scale = f.precision();
      if (f.hasLength() && f.length() <= SqlType.MAX_DECIMAL_PRECISION && f.length() >= scale && f.length() > 0) {
        t = SqlType.decimal(f.length(), scale);
      } else {
        if (f.hasLength() && f.length() > SqlType.MAX_DECIMAL_PRECISION) {
          throw new IllegalArgumentException("HDS-TYPE: " + col + ": precision " + f.length() + " is above "
              + SqlType.MAX_DECIMAL_PRECISION);
        }
        warnings.add(col + ": the number's precision is unknown; DECIMAL(38," + scale + ") is used");
        t = SqlType.decimal(SqlType.MAX_DECIMAL_PRECISION, Math.min(scale, SqlType.MAX_DECIMAL_PRECISION));
      }
    }
    if (declared != null) t = narrow(col, f.type(), declared);
    return new Mapped(t, List.copyOf(warnings));
  }

  private static SqlType narrow(String col, PipelineField.PipelineFieldType type, Declared d) {
    boolean ok = switch (d) {
      case INTEGER, SMALLINT -> type == PipelineField.PipelineFieldType.INTEGER;
      case DATE, TIME -> type == PipelineField.PipelineFieldType.DATE;
      case TIMESTAMP_WITH_TIME_ZONE -> type == PipelineField.PipelineFieldType.TIMESTAMP;
    };
    if (!ok) throw new IllegalArgumentException("HDS-TYPE: " + col + ": a " + type + " field cannot be declared " + d);
    return SqlType.of(SqlType.Name.valueOf(d.name()));
  }
}
