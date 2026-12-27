package com.crosswalkdata.helix.jdbc;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.sql.ParameterMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.List;
import org.apache.arrow.flight.sql.FlightSqlColumnMetadata;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * The values of a prepared statement's parameters, written into Arrow vectors of the types the server declared for
 * them. A value is converted only when nothing is lost (a whole number into a decimal, a date into a timestamp);
 * anything else is refused with the parameter's number and type, never rounded or cut.
 */
final class Parameters {

  private static final Object UNSET = new Object();

  private final Schema schema;
  private final Object[] values;

  Parameters(Schema schema) {
    this.schema = schema == null ? new Schema(List.of()) : schema;
    this.values = new Object[this.schema.getFields().size()];
    clear();
  }

  int count() {
    return values.length;
  }

  void clear() {
    java.util.Arrays.fill(values, UNSET);
  }

  void set(int index, Object value) throws SQLException {
    if (index < 1 || index > values.length) {
      throw new SQLException("there is no parameter " + index + "; the statement has " + values.length, "07009");
    }
    Field f = schema.getFields().get(index - 1);
    if (value != null) check(index, f, value);
    values[index - 1] = value;
  }

  /** The values as one Arrow row; null when the statement has no parameters. */
  VectorSchemaRoot root(BufferAllocator allocator) throws SQLException {
    if (values.length == 0) return null;
    for (int i = 0; i < values.length; i++) {
      if (values[i] == UNSET) throw new SQLException("parameter " + (i + 1) + " has no value", "07002");
    }
    VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
    try {
      root.allocateNew();
      for (int i = 0; i < values.length; i++) write(i + 1, root.getVector(i), values[i]);
      root.setRowCount(1);
      return root;
    } catch (SQLException | RuntimeException e) {
      root.close();
      throw e;
    }
  }

  // ------------------------------------------------------------------ conversions

  /** java.sql and java.util values as java.time values; anything else as it is. */
  static Object normalize(Object x) {
    if (x instanceof java.sql.Date d) return d.toLocalDate();
    if (x instanceof java.sql.Time t) return t.toLocalTime();
    if (x instanceof Timestamp t) return t.toLocalDateTime();
    if (x instanceof java.util.Date d) return LocalDateTime.ofInstant(d.toInstant(), ZoneId.systemDefault());
    if (x instanceof Integer || x instanceof Short || x instanceof Byte) return ((Number) x).longValue();
    if (x instanceof Float f) return f.doubleValue();
    if (x instanceof BigInteger b) return new BigDecimal(b);
    if (x instanceof Character c) return c.toString();
    if (x instanceof ZonedDateTime z) return z.toOffsetDateTime();
    return x;
  }

  static Object inZone(java.util.Date x, Calendar cal) {
    ZoneId zone = cal == null ? ZoneId.systemDefault() : cal.getTimeZone().toZoneId();
    if (x instanceof java.sql.Date d) return Instant.ofEpochMilli(d.getTime()).atZone(zone).toLocalDate();
    if (x instanceof java.sql.Time t) return Instant.ofEpochMilli(t.getTime()).atZone(zone).toLocalTime();
    Timestamp ts = (Timestamp) x;
    return LocalDateTime.ofInstant(ts.toInstant(), zone);
  }

  private static void check(int index, Field f, Object v) throws SQLException {
    // A dry run of the conversion, so a wrong value fails at setXxx, where the caller can see which one it was.
    convert(index, f, v);
  }

  private static SQLException wrong(int index, Field f, Object v, String why) {
    return new SQLException("parameter " + index + " is " + typeName(f) + "; " + why + " ("
        + v.getClass().getSimpleName() + ")", "22018");
  }

  /** The value in the vector's own terms: Long, Double, BigDecimal, String, Boolean, byte[], or a time count. */
  private static Object convert(int index, Field f, Object v) throws SQLException {
    ArrowType t = f.getType();
    switch (t.getTypeID()) {
      case Int: {
        BigDecimal d = number(index, f, v);
        long l;
        try {
          l = d.longValueExact();
        } catch (ArithmeticException e) {
          throw wrong(index, f, v, "the value isn't a whole number in range");
        }
        int bits = ((ArrowType.Int) t).getBitWidth();
        long min = bits == 64 ? Long.MIN_VALUE : -(1L << (bits - 1));
        long max = bits == 64 ? Long.MAX_VALUE : (1L << (bits - 1)) - 1;
        if (l < min || l > max) throw wrong(index, f, v, "the value is out of range");
        return l;
      }
      case FloatingPoint:
        if (v instanceof Number n) return n.doubleValue();
        throw wrong(index, f, v, "give a number");
      case Decimal: {
        ArrowType.Decimal dt = (ArrowType.Decimal) t;
        BigDecimal d = number(index, f, v);
        try {
          d = d.setScale(dt.getScale(), RoundingMode.UNNECESSARY);
        } catch (ArithmeticException e) {
          throw wrong(index, f, v, "the value has more than " + dt.getScale() + " decimal places");
        }
        if (d.precision() > dt.getPrecision()) throw wrong(index, f, v, "the value has too many digits");
        return d;
      }
      case Utf8:
      case LargeUtf8:
        if (v instanceof String || v instanceof Number || v instanceof Boolean) return v.toString();
        throw wrong(index, f, v, "give text");
      case Bool:
        if (v instanceof Boolean) return v;
        throw wrong(index, f, v, "give true or false");
      case Binary:
        if (v instanceof byte[]) return v;
        if (v instanceof String s) return s.getBytes(StandardCharsets.UTF_8);
        throw wrong(index, f, v, "give bytes");
      case Date:
        if (v instanceof LocalDate d) return d;
        if (v instanceof String s) return parse(index, f, v, () -> LocalDate.parse(s));
        throw wrong(index, f, v, "give a date");
      case Time:
        if (v instanceof LocalTime lt) return lt;
        if (v instanceof String s) return parse(index, f, v, () -> LocalTime.parse(s));
        throw wrong(index, f, v, "give a time");
      case Timestamp: {
        boolean zoned = ((ArrowType.Timestamp) t).getTimezone() != null;
        if (zoned) {
          if (v instanceof Instant || v instanceof OffsetDateTime) return v;
          if (v instanceof LocalDateTime ldt) return ldt.atZone(ZoneId.systemDefault()).toInstant();
          if (v instanceof LocalDate d) return d.atStartOfDay(ZoneId.systemDefault()).toInstant();
          if (v instanceof String s) return parse(index, f, v, () -> OffsetDateTime.parse(s));
          throw wrong(index, f, v, "give a timestamp");
        }
        if (v instanceof LocalDateTime) return v;
        if (v instanceof LocalDate d) return d.atStartOfDay();
        if (v instanceof String s) return parse(index, f, v, () -> LocalDateTime.parse(s.replace(' ', 'T')));
        throw wrong(index, f, v, "give a timestamp without a time zone");
      }
      case Null:
        throw wrong(index, f, v, "the server gave this parameter no type; only null can be sent");
      default:
        throw wrong(index, f, v, "this driver can't send values of this type yet");
    }
  }

  private interface Parse {
    Object get();
  }

  private static Object parse(int index, Field f, Object v, Parse p) throws SQLException {
    try {
      return p.get();
    } catch (RuntimeException e) {
      throw wrong(index, f, v, "the text isn't one in ISO-8601 form");
    }
  }

  private static BigDecimal number(int index, Field f, Object v) throws SQLException {
    if (v instanceof BigDecimal d) return d;
    if (v instanceof Long l) return BigDecimal.valueOf(l);
    if (v instanceof Double d) {
      if (d.isNaN() || d.isInfinite()) throw wrong(index, f, v, "the value isn't a finite number");
      return new BigDecimal(d.toString());
    }
    if (v instanceof Number n) return new BigDecimal(n.toString());
    if (v instanceof String s) {
      try {
        return new BigDecimal(s.trim());
      } catch (NumberFormatException e) {
        throw wrong(index, f, v, "the text isn't a number");
      }
    }
    throw wrong(index, f, v, "give a number");
  }

  private static void write(int index, FieldVector vector, Object value) throws SQLException {
    if (value == null) {
      if (!vector.getField().isNullable()) {
        throw new SQLException("parameter " + index + " can't be null", "22004");
      }
      vector.setNull(0);
      return;
    }
    Object v = convert(index, vector.getField(), value);
    if (vector instanceof BigIntVector x) x.setSafe(0, (Long) v);
    else if (vector instanceof IntVector x) x.setSafe(0, (int) (long) (Long) v);
    else if (vector instanceof SmallIntVector x) x.setSafe(0, (short) (long) (Long) v);
    else if (vector instanceof TinyIntVector x) x.setSafe(0, (byte) (long) (Long) v);
    else if (vector instanceof Float8Vector x) x.setSafe(0, (Double) v);
    else if (vector instanceof Float4Vector x) x.setSafe(0, (float) (double) (Double) v);
    else if (vector instanceof DecimalVector x) x.setSafe(0, (BigDecimal) v);
    else if (vector instanceof VarCharVector x) x.setSafe(0, ((String) v).getBytes(StandardCharsets.UTF_8));
    else if (vector instanceof LargeVarCharVector x) x.setSafe(0, ((String) v).getBytes(StandardCharsets.UTF_8));
    else if (vector instanceof BitVector x) x.setSafe(0, (Boolean) v ? 1 : 0);
    else if (vector instanceof VarBinaryVector x) x.setSafe(0, (byte[]) v);
    else if (vector instanceof DateDayVector x) x.setSafe(0, (int) ((LocalDate) v).toEpochDay());
    else if (vector instanceof DateMilliVector x) x.setSafe(0, ((LocalDate) v).toEpochDay() * 86_400_000L);
    else if (vector instanceof TimeSecVector x) x.setSafe(0, ((LocalTime) v).toSecondOfDay());
    else if (vector instanceof TimeMilliVector x) x.setSafe(0, (int) (((LocalTime) v).toNanoOfDay() / 1_000_000));
    else if (vector instanceof TimeMicroVector x) x.setSafe(0, ((LocalTime) v).toNanoOfDay() / 1_000);
    else if (vector instanceof TimeNanoVector x) x.setSafe(0, ((LocalTime) v).toNanoOfDay());
    else if (vector instanceof TimeStampVector x) x.setSafe(0, timestamp(index, vector.getField(), v));
    else throw wrong(index, vector.getField(), value, "this driver can't send values of this type yet");
  }

  private static long timestamp(int index, Field f, Object v) throws SQLException {
    Instant instant = v instanceof LocalDateTime ldt ? ldt.toInstant(ZoneOffset.UTC)
        : v instanceof OffsetDateTime o ? o.toInstant() : (Instant) v;
    TimeUnit unit = ((ArrowType.Timestamp) f.getType()).getUnit();
    long seconds = instant.getEpochSecond();
    int nanos = instant.getNano();
    try {
      return switch (unit) {
        case SECOND -> {
          if (nanos != 0) throw wrong(index, f, v, "the value has fractions of a second");
          yield seconds;
        }
        case MILLISECOND -> {
          if (nanos % 1_000_000 != 0) throw wrong(index, f, v, "the value is finer than milliseconds");
          yield Math.addExact(Math.multiplyExact(seconds, 1_000L), nanos / 1_000_000);
        }
        case MICROSECOND -> {
          if (nanos % 1_000 != 0) throw wrong(index, f, v, "the value is finer than microseconds");
          yield Math.addExact(Math.multiplyExact(seconds, 1_000_000L), nanos / 1_000);
        }
        case NANOSECOND -> Math.addExact(Math.multiplyExact(seconds, 1_000_000_000L), nanos);
      };
    } catch (ArithmeticException e) {
      throw wrong(index, f, v, "the value is out of range");
    }
  }

  // ------------------------------------------------------------------ metadata

  ParameterMetaData metaData() {
    return new ParameterMetaData() {
      private Field field(int i) throws SQLException {
        if (i < 1 || i > values.length) {
          throw new SQLException("there is no parameter " + i + "; the statement has " + values.length, "07009");
        }
        return schema.getFields().get(i - 1);
      }

      @Override
      public int getParameterCount() {
        return values.length;
      }

      @Override
      public int isNullable(int i) throws SQLException {
        return field(i).isNullable() ? parameterNullable : parameterNoNulls;
      }

      @Override
      public boolean isSigned(int i) throws SQLException {
        return switch (field(i).getType().getTypeID()) {
          case Int, FloatingPoint, Decimal -> true;
          default -> false;
        };
      }

      @Override
      public int getPrecision(int i) throws SQLException {
        return ArrowJdbcTypes.precision(field(i));
      }

      @Override
      public int getScale(int i) throws SQLException {
        return ArrowJdbcTypes.scale(field(i));
      }

      @Override
      public int getParameterType(int i) throws SQLException {
        return ArrowJdbcTypes.jdbcType(field(i));
      }

      @Override
      public String getParameterTypeName(int i) throws SQLException {
        return typeName(field(i));
      }

      @Override
      public String getParameterClassName(int i) throws SQLException {
        return ArrowJdbcTypes.className(field(i));
      }

      @Override
      public int getParameterMode(int i) throws SQLException {
        field(i);
        return parameterModeIn;
      }

      @Override
      public <T> T unwrap(Class<T> iface) throws SQLException {
        if (iface.isInstance(this)) return iface.cast(this);
        throw new SQLException("not a wrapper for " + iface.getName(), "HY000");
      }

      @Override
      public boolean isWrapperFor(Class<?> iface) {
        return iface.isInstance(this);
      }
    };
  }

  /** The SQL type name the server declared, else one from the Arrow type. */
  static String typeName(Field f) {
    String declared = new FlightSqlColumnMetadata(f.getMetadata()).getTypeName();
    return declared != null && !declared.isEmpty() ? declared : ArrowJdbcTypes.sqlName(f);
  }
}
