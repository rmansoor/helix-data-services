package com.crosswalkdata.helix.dataservices.sandbox;

import com.crosswalkdata.helix.dataservices.catalog.FileSystemDefinitionStore;
import com.crosswalkdata.helix.dataservices.catalog.PipelineField;
import com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType;
import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.catalog.Publisher;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.catalog.SqlType;
import com.crosswalkdata.helix.dataservices.catalog.TypeMapping;
import com.crosswalkdata.helix.dataservices.engine.ArrowTypes;
import com.crosswalkdata.helix.dataservices.engine.ServiceScan;
import com.crosswalkdata.helix.dataservices.engine.ServiceSources;
import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;
import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.duckdb.DuckDBConnection;
import org.duckdb.DuckDBResultSet;

/**
 * The sandbox's sample services, published in project {@code main} and served from an in-memory DuckDB database
 * standing in for pipelines:
 *
 * <ul>
 *   <li>{@code orders}: one row per order (1 million by default), with BIGINT, INTEGER, VARCHAR (with NULLs), DOUBLE,
 *       DECIMAL(12,2), DATE, TIMESTAMP and BOOLEAN columns;</li>
 *   <li>{@code customers}: 10,000 customers, to join with orders;</li>
 *   <li>{@code type_samples}: four rows, one of them NULL in every column but its id, with extreme and non-ASCII
 *       values;</li>
 *   <li>{@code orders_slow}: the orders, sent slowly (about 10 seconds for a million rows), to try cancel and
 *       timeouts.</li>
 * </ul>
 *
 * Scans send the requested columns and ignore pushed filters, which is allowed: the engine applies the whole query
 * again over what the scan sends.
 */
public final class SampleServices implements ServiceSources, AutoCloseable {
  static final int BATCH_ROWS = 10_000;
  static final long SLOW_MILLIS_PER_BATCH = 100;
  static final long CUSTOMERS = 10_000;

  public final ServiceCatalog catalog;
  private final DuckDBConnection data;
  private final long orders;

  public SampleServices(Path dir, long orders) throws SQLException {
    this.orders = orders;
    FileSystemDefinitionStore store = new FileSystemDefinitionStore(dir.resolve("services"));
    catalog = new ServiceCatalog(store, new ProjectList(List.of()));
    catalog.build();
    Publisher publisher = new Publisher(store, catalog, Clock.systemUTC());
    List<PipelineField> orderFields = List.of(
        new PipelineField("order_id", PipelineFieldType.INTEGER, 9, 0, true),
        new PipelineField("customer_id", PipelineFieldType.INTEGER, 9, 0, true),
        new PipelineField("region", PipelineFieldType.STRING, 20, null, false),
        new PipelineField("status", PipelineFieldType.STRING, 10, null, true),
        new PipelineField("quantity", PipelineFieldType.INTEGER, 4, 0, true),
        new PipelineField("unit_price", PipelineFieldType.NUMBER, 10, 2, true),
        new PipelineField("amount", PipelineFieldType.BIGNUMBER, 12, 2, true),
        new PipelineField("order_date", PipelineFieldType.DATE, null, null, true),
        new PipelineField("ordered_at", PipelineFieldType.TIMESTAMP, null, null, true),
        new PipelineField("shipped", PipelineFieldType.BOOLEAN, null, null, true));
    Map<String, TypeMapping.Declared> orderTypes = Map.of("quantity", TypeMapping.Declared.INTEGER,
        "order_date", TypeMapping.Declared.DATE);
    publish(publisher, "orders", "Sample orders: one row per order.", orderFields, orderTypes);
    publish(publisher, "orders_slow", "The sample orders, sent slowly: for trying cancel and timeouts.",
        orderFields, orderTypes);
    publish(publisher, "customers", "Sample customers, to join with orders on customer_id.", List.of(
        new PipelineField("customer_id", PipelineFieldType.INTEGER, 9, 0, true),
        new PipelineField("name", PipelineFieldType.STRING, 40, null, true),
        new PipelineField("segment", PipelineFieldType.STRING, 20, null, true),
        new PipelineField("country", PipelineFieldType.STRING, 2, null, true)), Map.of());
    publish(publisher, "type_samples", "One column of each type, with extreme values, non-ASCII text and NULLs.",
        List.of(
            new PipelineField("id", PipelineFieldType.INTEGER, 9, 0, true),
            new PipelineField("label", PipelineFieldType.STRING, 40, null, false),
            new PipelineField("whole", PipelineFieldType.INTEGER, 18, 0, false),
            new PipelineField("small", PipelineFieldType.INTEGER, 4, 0, false),
            new PipelineField("real_number", PipelineFieldType.NUMBER, null, null, false),
            new PipelineField("money", PipelineFieldType.BIGNUMBER, 18, 4, false),
            new PipelineField("day", PipelineFieldType.DATE, null, null, false),
            new PipelineField("moment", PipelineFieldType.DATE, null, null, false),
            new PipelineField("precise", PipelineFieldType.TIMESTAMP, null, null, false),
            new PipelineField("flag", PipelineFieldType.BOOLEAN, null, null, false)),
        Map.of("small", TypeMapping.Declared.SMALLINT, "day", TypeMapping.Declared.DATE));

    data = (DuckDBConnection) DriverManager.getConnection("jdbc:duckdb:");
    try (Statement st = data.createStatement()) {
      st.execute("CREATE TABLE orders AS SELECT i AS order_id, 1 + (i * 7919) % " + CUSTOMERS + " AS customer_id, "
          + "CASE WHEN i % 97 = 0 THEN NULL ELSE ['North', 'South', 'East', 'West', 'Central'][1 + i % 5] END "
          + "AS region, ['NEW', 'SHIPPED', 'DELIVERED', 'RETURNED', 'CANCELLED'][1 + (i // 7) % 5] AS status, "
          + "CAST(1 + (i * 31) % 20 AS INTEGER) AS quantity, "
          + "round(5 + ((i * 13) % 9500) / 100.0, 2) AS unit_price, "
          + "CAST((1 + (i * 31) % 20) * round(5 + ((i * 13) % 9500) / 100.0, 2) AS DECIMAL(12, 2)) AS amount, "
          + "CAST(DATE '2022-01-01' + CAST(i % 1461 AS INTEGER) AS DATE) AS order_date, "
          + "TIMESTAMP '2022-01-01 00:00:00' + to_seconds((i * 37) % 126230400) AS ordered_at, "
          + "i % 3 <> 0 AS shipped FROM range(1, " + (orders + 1) + ") t(i)");
      st.execute("CREATE TABLE customers AS SELECT i AS customer_id, 'Customer ' || i AS name, "
          + "['Retail', 'SMB', 'Enterprise'][1 + i % 3] AS segment, "
          + "['US', 'CA', 'GB', 'DE', 'FR', 'PK', 'IN', 'BR', 'JP', 'AU'][1 + i % 10] AS country "
          + "FROM range(1, " + (CUSTOMERS + 1) + ") t(i)");
      st.execute("CREATE TABLE type_samples (id BIGINT, label VARCHAR, whole BIGINT, small SMALLINT, "
          + "real_number DOUBLE, money DECIMAL(18, 4), day DATE, moment TIMESTAMP_MS, precise TIMESTAMP_NS, "
          + "flag BOOLEAN)");
      st.execute("INSERT INTO type_samples VALUES "
          + "(1, 'plain', 42, 7, 3.25, 1234.5678, DATE '2026-12-27', TIMESTAMP '2026-12-27 13:45:30.125', "
          + "TIMESTAMP_NS '2026-12-27 13:45:30.123456789', true), "
          + "(2, 'Zürich – 東京 – Ελλάδα', -9007199254740993, -32768, -1.5e300, -99999999999999.9999, "
          + "DATE '1900-01-01', TIMESTAMP '1970-01-01 00:00:00', TIMESTAMP_NS '1999-12-31 23:59:59.999999999', false), "
          + "(3, 'largest', 9223372036854775807, 32767, 1.7976931348623157e308, 99999999999999.9999, "
          + "DATE '9999-12-31', TIMESTAMP '9999-12-31 23:59:59.999', TIMESTAMP_NS '2200-01-01 00:00:00.000000001', "
          + "true), "
          + "(4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");
    }
  }

  private static void publish(Publisher publisher, String name, String description, List<PipelineField> fields,
                              Map<String, TypeMapping.Declared> declared) {
    publisher.publish(new Publisher.Request(ProjectList.DEFAULT, name, description, "/sandbox/" + name + ".hpl", "1",
        "Output", fields, declared, List.of(), List.of(), null, "sandbox"));
  }

  public long orders() {
    return orders;
  }

  @Override
  public ServiceScan open(ServiceCatalog.Entry service, ScanRequest request, BufferAllocator allocator)
      throws IOException {
    ServiceDefinition d = service.definition();
    String table = switch (d.name()) {
      case "orders", "orders_slow" -> "orders";
      case "customers" -> "customers";
      case "type_samples" -> "type_samples";
      default -> throw new IOException("HDS-SCAN-FAILED: the sandbox has no data for " + d.qualifiedName());
    };
    Schema schema = ArrowTypes.sourceSchema(d, request.columns());
    List<String> select = new ArrayList<>();
    for (ServiceDefinition.Column c : d.columns()) {
      if (request.columns().contains(c.name())) {
        select.add("CAST(" + quote(c.name()) + " AS " + duckType(c.type()) + ") AS " + quote(c.name()));
      }
    }
    // No columns (COUNT(*)): rows without values, counted from a dummy column.
    String sql = "SELECT " + (select.isEmpty() ? "1 AS one" : String.join(", ", select)) + " FROM " + table
        + (table.equals("customers") ? "" : " ORDER BY " + (table.equals("orders") ? "order_id" : "id"))
        + (request.limit() == null ? "" : " LIMIT " + request.limit());
    return new Scan(d.qualifiedName(), sql, schema, d.name().equals("orders_slow") ? SLOW_MILLIS_PER_BATCH : 0,
        allocator);
  }

  static String quote(String name) {
    return '"' + name.replace("\"", "\"\"") + '"';
  }

  static String duckType(SqlType t) {
    return switch (t.name()) {
      case VARCHAR -> "VARCHAR";
      case BIGINT -> "BIGINT";
      case INTEGER -> "INTEGER";
      case SMALLINT -> "SMALLINT";
      case DOUBLE -> "DOUBLE";
      case DECIMAL -> "DECIMAL(" + t.precision() + ", " + t.scale() + ")";
      case DATE -> "DATE";
      case TIME -> "TIME";
      case TIMESTAMP -> t.precision() != null && t.precision() > 6 ? "TIMESTAMP_NS"
          : t.precision() != null && t.precision() > 3 ? "TIMESTAMP" : "TIMESTAMP_MS";
      case TIMESTAMP_WITH_TIME_ZONE -> "TIMESTAMPTZ";
      case BOOLEAN -> "BOOLEAN";
      case VARBINARY -> "BLOB";
    };
  }

  /** One scan: runs its query on a connection of its own when the first batch is read. */
  private final class Scan implements ServiceScan {
    private final String service;
    private final String sql;
    private final Schema schema;
    private final long millisPerBatch;
    private final Stats stats = new Stats();
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final ArrowReader reader;
    private volatile Statement statement;
    private Connection connection;
    private DuckDBResultSet results;
    private ArrowReader source;

    Scan(String service, String sql, Schema schema, long millisPerBatch, BufferAllocator allocator) {
      this.service = service;
      this.sql = sql;
      this.schema = schema;
      this.millisPerBatch = millisPerBatch;
      this.reader = new ArrowReader(allocator) {
        @Override
        public boolean loadNextBatch() throws IOException {
          checkCancelled();
          if (source == null) start(allocator);
          if (millisPerBatch > 0) pause();
          if (!source.loadNextBatch()) {
            stats.finished = true;
            return false;
          }
          var in = source.getVectorSchemaRoot();
          if (schema.getFields().isEmpty()) {
            getVectorSchemaRoot().setRowCount(in.getRowCount());
          } else {
            try (ArrowRecordBatch b = new VectorUnloader(in).getRecordBatch()) {
              new VectorLoader(getVectorSchemaRoot()).load(b);
            }
          }
          stats.rowsRead.addAndGet(in.getRowCount());
          stats.rowsReturned.addAndGet(in.getRowCount());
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
          release();
        }

        @Override
        protected Schema readSchema() {
          return schema;
        }
      };
    }

    private void start(BufferAllocator allocator) throws IOException {
      try {
        connection = data.duplicate();
        statement = connection.createStatement();
        results = (DuckDBResultSet) statement.executeQuery(sql);
        source = (ArrowReader) results.arrowExportStream(allocator, BATCH_ROWS);
        List<Field> got = source.getVectorSchemaRoot().getSchema().getFields();
        for (int i = 0; i < schema.getFields().size(); i++) {
          Field want = schema.getFields().get(i);
          if (i >= got.size() || !want.getType().equals(got.get(i).getType())) {
            throw new IOException("HDS-SCAN-FAILED: the sandbox sent " + got + " for " + service + " but the service "
                + "has " + schema.getFields());
          }
        }
      } catch (SQLException e) {
        checkCancelled();
        throw new IOException("HDS-SCAN-FAILED: the sandbox scan of " + service + " failed: " + e.getMessage(), e);
      }
    }

    private void pause() throws IOException {
      long until = System.currentTimeMillis() + millisPerBatch;
      while (System.currentTimeMillis() < until) {
        checkCancelled();
        try {
          Thread.sleep(5);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException("HDS-SCAN-FAILED: interrupted", e);
        }
      }
    }

    private void checkCancelled() throws IOException {
      if (cancelled.get()) {
        if (stats.stoppedAtNanos == 0) stats.stoppedAtNanos = System.nanoTime();
        throw new IOException("HDS-SCAN-FAILED: the scan of " + service + " was cancelled");
      }
    }

    private void release() {
      try {
        if (source != null) source.close();
      } catch (Exception ignored) {
        // closing
      }
      for (AutoCloseable c : new AutoCloseable[] {results, statement, connection}) {
        try {
          if (c != null) c.close();
        } catch (Exception ignored) {
          // closing
        }
      }
    }

    @Override
    public ArrowReader reader() {
      return reader;
    }

    @Override
    public void cancel() {
      if (cancelled.compareAndSet(false, true)) {
        stats.cancelledAtNanos = System.nanoTime();
        Statement s = statement;
        try {
          if (s != null) s.cancel();
        } catch (SQLException ignored) {
          // the reader fails on its next batch anyway
        }
      }
    }

    @Override
    public Stats stats() {
      return stats;
    }

    @Override
    public void close() {
      try {
        reader.close();
      } catch (IOException ignored) {
        // released in closeReadSource
      }
    }
  }

  @Override
  public void close() throws SQLException {
    data.close();
  }
}
