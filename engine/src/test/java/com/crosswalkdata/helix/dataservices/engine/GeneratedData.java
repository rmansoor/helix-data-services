package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * Test data standing in for a pipeline: deterministic generated rows. It applies pushed filters, columns and limit
 * "at the source" and counts what it produced, so tests can see the effect of push-down. Values derive from the row
 * number only, so two scans always agree.
 */
public final class GeneratedData {

  /** One generated column. {@code value} returns a normalised Java value for filtering (Long, String, BigDecimal,
   *  Integer days, Boolean, or null). */
  interface Col {
    Field field();

    void write(FieldVector v, int idx, long row);

    Object value(long row);
  }

  private final String name;
  private final long rows;
  private final List<Col> cols;
  private final int batchRows;
  private volatile long sleepPerBatchMillis;

  private GeneratedData(String name, long rows, List<Col> cols, int batchRows) {
    this.name = name;
    this.rows = rows;
    this.cols = cols;
    this.batchRows = batchRows;
  }

  /** Slows the source down, for cancel and timeout tests. */
  public GeneratedData throttle(long millisPerBatch) {
    this.sleepPerBatchMillis = millisPerBatch;
    return this;
  }

  public long rows() {
    return rows;
  }

  public String name() {
    return name;
  }

  public Schema schema() {
    return new Schema(cols.stream().map(Col::field).toList());
  }

  static long mix(long x) {
    x += 0x9E3779B97F4A7C15L;
    x = (x ^ (x >>> 30)) * 0xBF58476D1CE4E5B9L;
    x = (x ^ (x >>> 27)) * 0x94D049BB133111EBL;
    return x ^ (x >>> 31);
  }

  static int pick(long row, int salt, int n) {
    return (int) Long.remainderUnsigned(mix(row * 31 + salt), n);
  }

  // ---------------------------------------------------------------- the two sample services

  public static final long CUSTOMERS = 100_000;
  static final String[] REGIONS = {"North", "South", "East", "West", "Central"};
  static final String[] STATUS = {"NEW", "SHIPPED", "DELIVERED", "RETURNED", "CANCELLED"};
  static final String[] SEGMENTS = {"Retail", "SMB", "Enterprise"};
  static final String[] COUNTRIES = {"US", "CA", "GB", "DE", "FR", "PK", "IN", "BR", "JP", "AU"};
  static final int EPOCH_2020 = 18262;

  /** orders: 10 columns of mixed types; region is NULL for about 1% of rows. */
  public static GeneratedData orders(long rows) {
    List<Col> c = new ArrayList<>();
    c.add(bigint("order_id", false, r -> r + 1));
    c.add(bigint("customer_id", false, r -> pick(r, 1, (int) CUSTOMERS) + 1L));
    c.add(varchar("region", true, r -> pick(r, 9, 100) == 0 ? null : REGIONS[pick(r, 2, REGIONS.length)]));
    c.add(varchar("status", false, r -> STATUS[pick(r, 3, STATUS.length)]));
    String[] products = new String[1000];
    for (int i = 0; i < products.length; i++) products[i] = "P-" + (1000 + i);
    c.add(varchar("product", false, r -> products[pick(r, 4, products.length)]));
    c.add(integer("quantity", r -> pick(r, 5, 20) + 1));
    c.add(float8("unit_price", r -> priceCents(r) / 100.0));
    c.add(decimal("amount", 12, 2, r -> (long) (pick(r, 5, 20) + 1) * priceCents(r)));
    c.add(date("order_date", r -> EPOCH_2020 + pick(r, 6, 1826)));
    c.add(bool("shipped", r -> {
      int s = pick(r, 3, STATUS.length);
      return s == 1 || s == 2;
    }));
    return new GeneratedData("orders", rows, c, 65_536);
  }

  static long priceCents(long r) {
    return 100 + pick(r, 7, 10_000);
  }

  /** customers: 100,000 rows. */
  public static GeneratedData customers() {
    List<Col> c = new ArrayList<>();
    c.add(bigint("customer_id", false, r -> r + 1));
    c.add(varchar("name", false, r -> "Customer " + (r + 1)));
    c.add(varchar("segment", false, r -> SEGMENTS[pick(r, 11, SEGMENTS.length)]));
    c.add(varchar("country", false, r -> COUNTRIES[pick(r, 12, COUNTRIES.length)]));
    return new GeneratedData("customers", CUSTOMERS, c, 65_536);
  }

  // ---------------------------------------------------------------- column helpers

  interface LongFn { long apply(long r); }

  interface IntFn { int apply(long r); }

  interface DblFn { double apply(long r); }

  interface StrFn { String apply(long r); }

  interface BoolFn { boolean apply(long r); }

  static Field field(String n, ArrowType t, boolean nullable) {
    return new Field(n, new FieldType(nullable, t, null), null);
  }

  static Col bigint(String n, boolean nullable, LongFn f) {
    Field fd = field(n, new ArrowType.Int(64, true), nullable);
    return new Col() {
      public Field field() { return fd; }
      public void write(FieldVector v, int i, long r) { ((BigIntVector) v).set(i, f.apply(r)); }
      public Object value(long r) { return f.apply(r); }
    };
  }

  static Col integer(String n, IntFn f) {
    Field fd = field(n, new ArrowType.Int(32, true), false);
    return new Col() {
      public Field field() { return fd; }
      public void write(FieldVector v, int i, long r) { ((IntVector) v).set(i, f.apply(r)); }
      public Object value(long r) { return (long) f.apply(r); }
    };
  }

  static Col float8(String n, DblFn f) {
    Field fd = field(n, new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE), false);
    return new Col() {
      public Field field() { return fd; }
      public void write(FieldVector v, int i, long r) { ((Float8Vector) v).set(i, f.apply(r)); }
      public Object value(long r) { return BigDecimal.valueOf(f.apply(r)); }
    };
  }

  static Col decimal(String n, int p, int s, LongFn unscaled) {
    Field fd = field(n, new ArrowType.Decimal(p, s, 128), false);
    return new Col() {
      public Field field() { return fd; }
      public void write(FieldVector v, int i, long r) { ((DecimalVector) v).set(i, unscaled.apply(r)); }
      public Object value(long r) { return BigDecimal.valueOf(unscaled.apply(r), s); }
    };
  }

  static Col date(String n, IntFn days) {
    Field fd = field(n, new ArrowType.Date(DateUnit.DAY), false);
    return new Col() {
      public Field field() { return fd; }
      public void write(FieldVector v, int i, long r) { ((DateDayVector) v).set(i, days.apply(r)); }
      public Object value(long r) { return days.apply(r); }
    };
  }

  static Col bool(String n, BoolFn f) {
    Field fd = field(n, ArrowType.Bool.INSTANCE, false);
    return new Col() {
      public Field field() { return fd; }
      public void write(FieldVector v, int i, long r) { ((BitVector) v).set(i, f.apply(r) ? 1 : 0); }
      public Object value(long r) { return f.apply(r); }
    };
  }

  static Col varchar(String n, boolean nullable, StrFn f) {
    Field fd = field(n, ArrowType.Utf8.INSTANCE, nullable);
    return new Col() {
      public Field field() { return fd; }
      public void write(FieldVector v, int i, long r) {
        String s = f.apply(r);
        if (s == null) ((VarCharVector) v).setNull(i);
        else ((VarCharVector) v).setSafe(i, s.getBytes(StandardCharsets.UTF_8));
      }
      public Object value(long r) { return f.apply(r); }
    };
  }

  // ---------------------------------------------------------------- the scan

  /** Starts a scan; {@code failAfterBatches} > 0 makes the "pipeline" fail after that many batches. */
  public ServiceScan open(ScanRequest request, BufferAllocator allocator, int failAfterBatches) {
    ServiceScan.Stats stats = new ServiceScan.Stats();
    java.util.concurrent.atomic.AtomicBoolean cancelled = new java.util.concurrent.atomic.AtomicBoolean();
    lastCancelled = cancelled;
    List<Col> out = new ArrayList<>();
    for (Col c : cols) {
      if (request.columns().contains(c.field().getName())) out.add(c);
    }
    Schema schema = new Schema(out.stream().map(Col::field).toList());
    long limit = request.limit() == null ? Long.MAX_VALUE : request.limit();
    lastRequest = request;

    ArrowReader reader = new ArrowReader(allocator) {
      long next;
      long emitted;
      int batchNo;

      @Override
      public boolean loadNextBatch() throws IOException {
        if (cancelled.get()) {
          if (stats.stoppedAtNanos == 0) stats.stoppedAtNanos = System.nanoTime();
          throw new IOException("HDS-SCAN-FAILED: scan of " + name + " cancelled");
        }
        if (failAfterBatches > 0 && batchNo++ == failAfterBatches) {
          stats.stoppedAtNanos = System.nanoTime();
          throw new IOException("HDS-SCAN-FAILED: worker lost during the scan of " + name);
        }
        if (next >= rows || emitted >= limit) {
          stats.finished = true;
          return false;
        }
        if (sleepPerBatchMillis > 0) {
          long until = System.currentTimeMillis() + sleepPerBatchMillis;
          while (System.currentTimeMillis() < until) {
            if (cancelled.get()) {
              stats.stoppedAtNanos = System.nanoTime();
              throw new IOException("HDS-SCAN-FAILED: scan of " + name + " cancelled");
            }
            try {
              Thread.sleep(5);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IOException("interrupted", e);
            }
          }
        }
        VectorSchemaRoot root = getVectorSchemaRoot();
        for (FieldVector v : root.getFieldVectors()) v.setInitialCapacity(batchRows);
        root.allocateNew();
        int n = 0;
        long gen = 0;
        while (n < batchRows && next < rows && emitted < limit) {
          long r = next++;
          gen++;
          if (!matches(request.filters(), r)) continue;
          for (int i = 0; i < out.size(); i++) out.get(i).write(root.getVector(i), n, r);
          n++;
          emitted++;
        }
        for (FieldVector v : root.getFieldVectors()) v.setValueCount(n);
        root.setRowCount(n);
        stats.rowsRead.addAndGet(gen);
        stats.rowsReturned.addAndGet(n);
        stats.batches.incrementAndGet();
        return true;
      }

      @Override
      public long bytesRead() {
        return 0;
      }

      @Override
      protected void closeReadSource() {
        if (!stats.finished && stats.stoppedAtNanos == 0) stats.stoppedAtNanos = System.nanoTime();
      }

      @Override
      protected Schema readSchema() {
        return schema;
      }
    };
    return new ServiceScan() {
      public ArrowReader reader() { return reader; }
      public void cancel() {
        if (cancelled.compareAndSet(false, true)) stats.cancelledAtNanos = System.nanoTime();
      }
      public Stats stats() { return stats; }
      public void close() {
        try {
          reader.close();
        } catch (IOException ignored) {
          // test source
        }
      }
    };
  }

  volatile ScanRequest lastRequest;
  private volatile java.util.concurrent.atomic.AtomicBoolean lastCancelled;

  /** Whether the last scan started was cancelled at its source. */
  public boolean lastScanCancelled() {
    return lastCancelled != null && lastCancelled.get();
  }

  private Col col(String n) {
    for (Col c : cols) if (c.field().getName().equalsIgnoreCase(n)) return c;
    throw new IllegalArgumentException("no column " + n + " in " + name);
  }

  boolean matches(List<ScanRequest.PushedFilter> filters, long r) {
    for (ScanRequest.PushedFilter f : filters) if (!eval(f, r)) return false;
    return true;
  }

  boolean eval(ScanRequest.PushedFilter f, long r) {
    switch (f.op()) {
      case AND:
        for (ScanRequest.PushedFilter t : f.terms()) if (!eval(t, r)) return false;
        return true;
      case OR:
        for (ScanRequest.PushedFilter t : f.terms()) if (eval(t, r)) return true;
        return false;
      default:
        return test(f, col(f.column()).value(r));
    }
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  static boolean test(ScanRequest.PushedFilter f, Object v) {
    switch (f.op()) {
      case IS_NULL: return v == null;
      case IS_NOT_NULL: return v != null;
      default:
    }
    if (v == null) return false; // SQL: a comparison with NULL is never true
    switch (f.op()) {
      case IN:
        for (Object o : f.values()) if (o != null && cmp(v, o) == 0) return true;
        return false;
      case LIKE_PREFIX: return ((String) v).startsWith((String) f.values().get(0));
      default:
    }
    Object o = f.values().get(0);
    if (o == null) return false;
    int c = cmp(v, o);
    return switch (f.op()) {
      case EQ -> c == 0;
      case NE -> c != 0;
      case LT -> c < 0;
      case LE -> c <= 0;
      case GT -> c > 0;
      case GE -> c >= 0;
      default -> throw new IllegalArgumentException("unsupported pushed operator " + f.op());
    };
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  static int cmp(Object a, Object b) {
    if (a instanceof Number x && b instanceof Number y) {
      if (x instanceof Long && y instanceof Long) return Long.compare(x.longValue(), y.longValue());
      return new BigDecimal(x.toString()).compareTo(new BigDecimal(y.toString()));
    }
    if (a instanceof Boolean x && b instanceof Boolean y) return Boolean.compare(x, y);
    return ((Comparable) a).compareTo(b.toString());
  }
}
