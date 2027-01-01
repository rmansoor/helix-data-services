package com.crosswalkdata.helix.dataservices.tray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.catalog.SqlType;
import com.crosswalkdata.helix.dataservices.engine.EngineException;
import com.crosswalkdata.helix.dataservices.engine.EngineSettings;
import com.crosswalkdata.helix.dataservices.engine.Fixture;
import com.crosswalkdata.helix.dataservices.engine.PlannedQuery;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import com.crosswalkdata.helix.dataservices.engine.RunningQuery;
import com.crosswalkdata.helix.dataservices.engine.ServiceScan;
import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;
import com.crosswalkdata.helix.dataservices.pushdown.StepKind;
import com.crosswalkdata.helix.dataservices.pushdown.WorkerPushDown;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Scans through Tray's rows transport (CWDI-492), against a stand-in for Tray that serves the engine fixture's
 * generated rows as Arrow, the way a worker without push-down would, then Tray's end line. SQL through the engine must
 * give DuckDB's answer, and every way a scan can go wrong must fail the query, never shorten it.
 */
class TrayServiceSourcesTest {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final String TOKEN = "tray-token-" + Long.toHexString(System.nanoTime());

  @TempDir static Path dir;
  static Fixture fx;
  static BufferAllocator allocator;
  static java.sql.Connection baseline;

  HttpServer tray;
  final List<JsonNode> asked = new CopyOnWriteArrayList<>();
  final List<String> tokens = new CopyOnWriteArrayList<>();
  /** What the stand-in does: normal, or one of the failures. */
  volatile String mode = "normal";
  final AtomicBoolean callerGone = new AtomicBoolean();
  volatile CountDownLatch started = new CountDownLatch(1);
  QueryEngine engine;

  @BeforeAll
  static void fixture() throws Exception {
    allocator = new RootAllocator();
    fx = new Fixture(dir, 20_000);
    baseline = fx.baseline(allocator);
  }

  @AfterAll
  static void done() throws Exception {
    baseline.close();
    allocator.close();
  }

  @BeforeEach
  void start() throws Exception {
    tray = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    tray.setExecutor(Executors.newCachedThreadPool());
    tray.createContext("/api/v1/rows", this::rows);
    tray.start();
    engine = new QueryEngine(fx.catalog, sources(), EngineSettings.defaults(Fixture.work("work-tray")).withSlots(2));
  }

  @AfterEach
  void stop() throws Exception {
    engine.close();
    tray.stop(0);
  }

  TrayServiceSources sources() {
    return new TrayServiceSources(new TrayServiceSources.Settings(
        URI.create("http://127.0.0.1:" + tray.getAddress().getPort()), () -> TOKEN, "repository", null, 1_000_000,
        1L << 30, 60, Duration.ofSeconds(20)), HttpClient.newHttpClient());
  }

  /** The stand-in for Tray: the fixture's rows of the asked columns, as Arrow, then the end line. */
  void rows(HttpExchange ex) throws IOException {
    try (ex) {
      JsonNode body = JSON.readTree(ex.getRequestBody().readAllBytes());
      asked.add(body);
      tokens.add(ex.getRequestHeaders().getFirst("Authorization"));
      started.countDown();
      if (mode.equals("busy")) {
        byte[] b = "{\"error\":\"no_worker\",\"message\":\"No worker can read these rows now\"}"
            .getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(503, b.length);
        ex.getResponseBody().write(b);
        return;
      }
      JsonNode scan = body.get("scan");
      String name = scan.get("service").asText().substring(scan.get("service").asText().indexOf('.') + 1);
      List<String> columns = new ArrayList<>();
      scan.get("columns").forEach(c -> columns.add(c.get("name").asText()));
      Long limit = scan.get("limit").isNull() ? null : scan.get("limit").asLong();
      ex.getResponseHeaders().add("Content-Type", TrayServiceSources.ARROW_STREAM);
      ex.sendResponseHeaders(200, 0);
      OutputStream out = ex.getResponseBody();
      long rows = 0;
      int batches = 0;
      try (BufferAllocator a = new RootAllocator();
           ServiceScan s = fx.data.get(name).open(new ScanRequest("main", name, columns, List.of(), limit), a, 0)) {
        ArrowReader r = s.reader();
        ArrowStreamWriter w = new ArrowStreamWriter(r.getVectorSchemaRoot(), null, out);
        w.start();
        while (r.loadNextBatch()) {
          w.writeBatch();
          out.flush();
          rows += r.getVectorSchemaRoot().getRowCount();
          if (mode.equals("break") && ++batches == 1) {
            return; // the worker was lost: Tray's relay ends without an end line (not even its own)
          }
          if (mode.equals("slow")) {
            Thread.sleep(200);
          }
        }
        if (mode.equals("slow")) { // a pipeline that goes on: the same batch again until the caller goes
          long until = System.currentTimeMillis() + 30_000;
          while (System.currentTimeMillis() < until) {
            w.writeBatch();
            out.flush();
            Thread.sleep(50);
          }
        }
        w.end();
      } catch (IOException e) {
        callerGone.set(true);
        return;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
      String end = switch (mode) {
        case "error" -> "{\"end\":true,\"rows\":" + rows + ",\"bytes\":1,\"stoppedBy\":\"maxRows\",\"error\":\"the scan "
            + "reached maxRows (10 rows); a data service scan never returns part of the rows\",\"pushDown\":null}";
        case "miscount" -> "{\"end\":true,\"rows\":" + (rows + 1) + ",\"bytes\":1,\"stoppedBy\":null,\"error\":null,"
            + "\"pushDown\":null}";
        case "no-end" -> "";
        default -> "{\"end\":true,\"rows\":" + rows + ",\"bytes\":1,\"stoppedBy\":null,\"error\":null,"
            + "\"pushDown\":\"version_mismatch\"}";
      };
      out.write((end.isEmpty() ? "" : end + "\n").getBytes(StandardCharsets.UTF_8));
    }
  }

  List<List<String>> sql(String sql, String user) throws Exception {
    PlannedQuery plan = engine.prepare(sql, QueryContext.ALL);
    try (RunningQuery rq = engine.execute(plan, List.of(), allocator, null, 0, user)) {
      return Fixture.read(rq.result());
    }
  }

  @Test
  void sqlOverTrayScansGivesDuckDbsAnswer() throws Exception {
    String[] queries = {
        "SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM orders GROUP BY region ORDER BY region",
        "SELECT o.order_id, c.name FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
            + "WHERE o.quantity > 18 ORDER BY o.order_id LIMIT 50",
        "SELECT order_id, CAST(order_date AS VARCHAR) AS d, CASE WHEN shipped THEN 'y' ELSE 'n' END AS s FROM orders "
            + "WHERE region = 'North' ORDER BY order_id LIMIT 25"};
    for (String q : queries) {
      assertEquals(Fixture.baselineQuery(baseline, q), sql(q, "alice"), q);
    }
    JsonNode first = asked.get(0);
    assertEquals("Bearer " + TOKEN, tokens.get(0));
    assertEquals("arrow", first.get("format").asText());
    assertEquals("repository", first.get("source").get("type").asText());
    assertEquals("/public/main/orders.hpl", first.get("source").get("path").asText());
    assertEquals("Output", first.get("step").asText());
    JsonNode scan = first.get("scan");
    assertEquals("main.orders", scan.get("service").asText());
    assertEquals("main", scan.get("project").asText());
    assertEquals("1", scan.get("version").asText());
    assertEquals("alice", scan.get("owner").asText(), "the scan counts for the querying user");
    assertEquals(List.of("region", "amount"), names(scan.get("columns")));
    assertEquals("DECIMAL", scan.get("columns").get(1).get("type").asText());
    assertEquals(12, scan.get("columns").get(1).get("precision").asInt());
    assertEquals(2, scan.get("columns").get(1).get("scale").asInt());
    assertTrue(scan.get("pushDown").isNull(), "the fixture's services have no push-down plan");
  }

  @Test
  void aLimitReachesTheScan() throws Exception {
    sql("SELECT order_id FROM orders LIMIT 7", null);
    assertEquals(7, asked.get(0).get("scan").get("limit").asLong());
    assertFalse(asked.get(0).get("scan").has("owner"));
  }

  /** CWDI-513 live check: a filter the worker can't apply must not lose rows to a limit it applies first. */
  @Test
  void aLimitWithAFilterNotPushedStaysInTheEngine() throws Exception {
    String q = "SELECT order_id FROM orders WHERE region = 'North' AND quantity > 18 ORDER BY order_id LIMIT 5";
    assertEquals(Fixture.baselineQuery(baseline, q), sql(q, null));
    assertTrue(asked.get(0).get("scan").get("limit").isNull(), "no limit on the service step's rows");
    assertTrue(asked.get(0).get("scan").get("pushDown").isNull());
  }

  @Test
  void aLimitInTraysEndLineFailsTheQueryWithRowLimit() {
    mode = "error";
    EngineException e = assertThrows(EngineException.class, () -> sql("SELECT COUNT(*) FROM orders", "alice"));
    assertEquals("HDS-ROW-LIMIT", e.code(), "CWDI-499: a limit that would cut the result is its own error");
    assertTrue(e.getMessage().contains("reached its maxRows limit on Tray"), e.getMessage());
    assertTrue(e.getMessage().contains("scan.maxRows"), "says what to change: " + e.getMessage());
  }

  /** The story's test from the engine's side: a stream that breaks off is an error, not a short result. */
  @Test
  void aStreamThatBreaksOffFailsTheQuery() {
    for (String m : List.of("break", "no-end", "miscount")) {
      mode = m;
      EngineException e = assertThrows(EngineException.class,
          () -> sql("SELECT COUNT(*) FROM orders", "alice"), m);
      assertEquals("HDS-SCAN-FAILED", e.code(), m);
    }
  }

  @Test
  void theReaderFailsWhenTheStreamBreaksOff() throws Exception {
    for (String m : List.of("break", "no-end", "miscount")) {
      mode = m;
      var entry = fx.catalog.get("main", "orders").orElseThrow();
      try (ServiceScan scan = sources().open(entry, new ScanRequest("main", "orders", List.of("order_id"), List.of(),
          null), allocator, "alice")) {
        long rows = 0;
        IOException e = null;
        try {
          while (scan.reader().loadNextBatch()) rows += scan.reader().getVectorSchemaRoot().getRowCount();
        } catch (IOException x) {
          e = x;
        }
        assertTrue(e != null && e.getMessage().startsWith("HDS-SCAN-FAILED"), m);
      }
    }
  }

  /**
   * Once a scan has failed, every later call gives the same reason. (DuckDB may ask a failed stream again from
   * another thread; on CI that second call used to read an already-read refusal and lose Tray's reason.)
   */
  @Test
  void aFailedScanGivesTheSameReasonEveryTime() throws Exception {
    mode = "busy";
    var entry = fx.catalog.get("main", "orders").orElseThrow();
    try (ServiceScan scan = sources().open(entry, new ScanRequest("main", "orders", List.of("order_id"), List.of(),
        null), allocator, "alice")) {
      IOException first = assertThrows(IOException.class, () -> scan.reader().loadNextBatch());
      IOException again = assertThrows(IOException.class, () -> scan.reader().loadNextBatch());
      assertTrue(first.getMessage().contains("no free worker slot [no_worker]"), first.getMessage());
      assertEquals(first.getMessage(), again.getMessage());
    }
    assertEquals(1, asked.size(), "Tray was asked once");
  }

  @Test
  void noFreeWorkerSaysSo() {
    mode = "busy";
    EngineException e = assertThrows(EngineException.class, () -> sql("SELECT COUNT(*) FROM orders", "alice"));
    // CWDI-620: busy, as admission control answers, so the client can try again
    assertEquals("HDS-BUSY", e.code());
    assertTrue(e.getMessage().startsWith("HDS-BUSY: the scan of main.orders found no free worker slot [no_worker]"),
        e.getMessage());
  }

  @Test
  void cancelClosesTheCallSoTrayStopsTheWorker() throws Exception {
    mode = "slow";
    PlannedQuery plan = engine.prepare("SELECT region, COUNT(*) FROM orders GROUP BY region", QueryContext.ALL);
    RunningQuery rq = engine.execute(plan, List.of(), allocator, null, 0, "alice");
    Thread t = new Thread(() -> {
      try {
        Fixture.read(rq.result());
      } catch (Exception ignored) {
        // cancelled
      }
    });
    t.start();
    assertTrue(started.await(20, TimeUnit.SECONDS));
    Thread.sleep(300);
    long at = System.nanoTime();
    rq.cancel();
    t.join(10_000);
    rq.close();
    long until = System.currentTimeMillis() + 5_000;
    while (!callerGone.get() && System.currentTimeMillis() < until) Thread.sleep(20);
    assertTrue(callerGone.get(), "Tray's side saw the caller go");
    assertTrue(System.nanoTime() - at < 5_000_000_000L);
  }

  @Test
  void pushDownGoesAsJsonWithTermsAndPlainValues() throws Exception {
    WorkerPushDown.SourceRead read = new WorkerPushDown.SourceRead("orders_in", StepKind.TABLE_INPUT,
        List.of("id", "region", "day"), List.of(
            new ScanRequest.PushedFilter("region", ScanRequest.Op.EQ, List.of("eu")),
            ScanRequest.PushedFilter.or(List.of(
                new ScanRequest.PushedFilter("day", ScanRequest.Op.GE, List.of(20454)),
                new ScanRequest.PushedFilter("amount", ScanRequest.Op.IN, java.util.Arrays.asList(1L, null,
                    new BigDecimal("2.50")))))),
        10L, Map.of("day", SqlType.of(SqlType.Name.DATE)));
    String p = JSON.writeValueAsString(TrayServiceSources.pushDown(read));
    assertEquals("{\"step\":\"orders_in\",\"kind\":\"TABLE_INPUT\",\"columns\":[\"id\",\"region\",\"day\"],"
        + "\"filters\":[{\"column\":\"region\",\"op\":\"EQ\",\"values\":[\"eu\"]},{\"op\":\"OR\",\"terms\":["
        + "{\"column\":\"day\",\"op\":\"GE\",\"values\":[20454]},{\"column\":\"amount\",\"op\":\"IN\","
        + "\"values\":[1,null,2.50]}]}],\"limit\":10,\"fieldTypes\":{\"day\":\"DATE\"}}", p);
  }

  @Test
  void stopAfterGoesOnlyWhenSet() throws Exception {
    WorkerPushDown.SourceRead with = new WorkerPushDown.SourceRead("orders_in", StepKind.TABLE_INPUT, List.of("id"),
        List.of(new ScanRequest.PushedFilter("region", ScanRequest.Op.EQ, List.of("eu"))), null, Map.of(), 25L);
    JsonNode p = JSON.valueToTree(TrayServiceSources.pushDown(with));
    assertEquals(25, p.get("stopAfter").asInt());
    assertTrue(p.get("limit").isNull());
    WorkerPushDown.SourceRead without = new WorkerPushDown.SourceRead("orders_in", StepKind.TABLE_INPUT, List.of("id"),
        List.of(), 10L, Map.of());
    assertTrue(!JSON.valueToTree(TrayServiceSources.pushDown(without)).has("stopAfter"), "older workers see no change");
  }

  static List<String> names(JsonNode columns) {
    List<String> out = new ArrayList<>();
    columns.forEach(c -> out.add(c.get("name").asText()));
    return out;
  }
}
