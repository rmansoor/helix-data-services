package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;

import com.crosswalkdata.helix.dataservices.catalog.FileSystemDefinitionStore;
import com.crosswalkdata.helix.dataservices.catalog.PipelineField;
import com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType;
import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.catalog.Publisher;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.catalog.TypeMapping;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.duckdb.DuckDBConnection;

/** A catalog with two published services (orders, customers) backed by generated data, plus a plain-DuckDB baseline. */
public final class Fixture {
  public final ServiceCatalog catalog;
  public final Publisher publisher;
  public final Map<String, GeneratedData> data = new ConcurrentHashMap<>();
  public final ServiceSources sources;

  public Fixture(Path dir, long orderRows) {
    FileSystemDefinitionStore store = new FileSystemDefinitionStore(dir.resolve("repo"));
    catalog = new ServiceCatalog(store, new ProjectList(List.of("sales")));
    catalog.build();
    publisher = new Publisher(store, catalog, Clock.systemUTC());
    publishOrders("main", "orders", List.of());
    publish("main", "customers", "/public/customers.hpl", List.of(
        new PipelineField("customer_id", PipelineFieldType.INTEGER, 9, 0, true),
        new PipelineField("name", PipelineFieldType.STRING, 40, null, false),
        new PipelineField("segment", PipelineFieldType.STRING, 20, null, false),
        new PipelineField("country", PipelineFieldType.STRING, 2, null, false)), Map.of(), List.of());
    data.put("orders", GeneratedData.orders(orderRows));
    data.put("customers", GeneratedData.customers());
    sources = (entry, request, allocator) -> {
      GeneratedData d = data.get(entry.definition().name());
      if (d == null) throw new IOException("no data for " + entry.definition().qualifiedName());
      Long cut = cutAt.get(entry.definition().name());
      if (cut == null || request.limit() != null && request.limit() <= cut) {
        return d.open(request, allocator, failAfter.getOrDefault(entry.definition().name(), 0));
      }
      // a source that stops at its row limit and says the scan was cut (CWDI-517)
      ServiceScan s = d.open(new com.crosswalkdata.helix.dataservices.pushdown.ScanRequest(request.project(),
          request.service(), request.columns(), request.filters(), cut, request.parameters()), allocator, 0);
      s.stats().cut = true;
      return s;
    };
  }

  public final Map<String, Integer> failAfter = new ConcurrentHashMap<>();
  /** Services whose scans stop after this many rows and say they were cut at their row limit (CWDI-517). */
  public final Map<String, Long> cutAt = new ConcurrentHashMap<>();

  void publishOrders(String project, String name, List<ServiceDefinition.Lineage> lineage) {
    publish(project, name, "/public/" + project + "/" + name + ".hpl", List.of(
        new PipelineField("order_id", PipelineFieldType.INTEGER, 9, 0, true),
        new PipelineField("customer_id", PipelineFieldType.INTEGER, 9, 0, true),
        new PipelineField("region", PipelineFieldType.STRING, 20, null, false),
        new PipelineField("status", PipelineFieldType.STRING, 10, null, false),
        new PipelineField("product", PipelineFieldType.STRING, 10, null, false),
        new PipelineField("quantity", PipelineFieldType.INTEGER, 4, 0, false),
        new PipelineField("unit_price", PipelineFieldType.NUMBER, 10, 2, false),
        new PipelineField("amount", PipelineFieldType.BIGNUMBER, 12, 2, false),
        new PipelineField("order_date", PipelineFieldType.DATE, null, null, false),
        new PipelineField("shipped", PipelineFieldType.BOOLEAN, null, null, false)),
        Map.of("quantity", TypeMapping.Declared.INTEGER, "order_date", TypeMapping.Declared.DATE), lineage);
  }

  void publish(String project, String name, String pipeline, List<PipelineField> fields,
               Map<String, TypeMapping.Declared> declared, List<ServiceDefinition.Lineage> lineage) {
    publisher.publish(new Publisher.Request(project, name, null, pipeline, "1", "Output", fields, declared, List.of(),
        lineage, null, "test"));
  }

  // ------------------------------------------------------------------ rows

  public static String norm(Object v) {
    if (v == null) return "NULL";
    if (v instanceof BigDecimal b) return b.stripTrailingZeros().toPlainString();
    if (v instanceof Double d) return String.format("%.6f", d);
    if (v instanceof Float d) return String.format("%.6f", d);
    if (v instanceof Number n) return new BigDecimal(n.toString()).stripTrailingZeros().toPlainString();
    return v.toString();
  }

  public static List<List<String>> read(ArrowReader r) throws IOException {
    List<List<String>> out = new ArrayList<>();
    VectorSchemaRoot root = r.getVectorSchemaRoot();
    while (r.loadNextBatch()) {
      for (int i = 0; i < root.getRowCount(); i++) {
        List<String> row = new ArrayList<>();
        for (FieldVector v : root.getFieldVectors()) {
          Object o = v.getObject(i);
          if (v instanceof org.apache.arrow.vector.DateDayVector d && !d.isNull(i)) {
            o = java.time.LocalDate.ofEpochDay(d.get(i));
          }
          row.add(norm(o));
        }
        out.add(row);
      }
    }
    return out;
  }

  public static List<List<String>> read(ResultSet rs) throws SQLException {
    List<List<String>> out = new ArrayList<>();
    int n = rs.getMetaData().getColumnCount();
    while (rs.next()) {
      List<String> row = new ArrayList<>();
      for (int i = 1; i <= n; i++) {
        Object o = rs.getObject(i);
        if (o instanceof java.sql.Date d) o = d.toLocalDate();
        row.add(norm(o));
      }
      out.add(row);
    }
    return out;
  }

  /** A DuckDB database with the services loaded as native tables: the "plain DuckDB" baseline. */
  public Connection baseline(BufferAllocator allocator) throws Exception {
    Connection c = DriverManager.getConnection("jdbc:duckdb:");
    DuckDBConnection d = c.unwrap(DuckDBConnection.class);
    for (Map.Entry<String, GeneratedData> e : data.entrySet()) {
      List<String> all = e.getValue().schema().getFields().stream().map(f -> f.getName()).toList();
      try (ServiceScan s = e.getValue().open(new ScanRequest("main", e.getKey(), all, List.of(), null), allocator, 0);
           var stream = org.apache.arrow.c.ArrowArrayStream.allocateNew(allocator)) {
        org.apache.arrow.c.Data.exportArrayStream(allocator, s.reader(), stream);
        d.registerArrowStream(e.getKey() + "_load", stream);
        try (Statement st = c.createStatement()) {
          st.execute("CREATE TABLE " + e.getKey() + " AS SELECT * FROM " + e.getKey() + "_load");
        }
      }
    }
    return c;
  }

  public static List<List<String>> baselineQuery(Connection c, String sql, Object... params) throws SQLException {
    try (PreparedStatement ps = c.prepareStatement(sql)) {
      for (int i = 0; i < params.length; i++) ps.setObject(i + 1, params[i]);
      try (ResultSet rs = ps.executeQuery()) {
        return read(rs);
      }
    }
  }

  public static Path work(String name) throws IOException {
    return Files.createDirectories(Path.of("target", name)).toAbsolutePath();
  }
}
