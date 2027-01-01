package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.engine.EngineException;
import com.crosswalkdata.helix.dataservices.engine.EngineSettings;
import com.crosswalkdata.helix.dataservices.engine.Fixture;
import com.crosswalkdata.helix.dataservices.engine.PlannedQuery;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import com.crosswalkdata.helix.dataservices.engine.RunningQuery;
import com.crosswalkdata.helix.dataservices.engine.ServiceScan;
import com.crosswalkdata.helix.dataservices.engine.ServiceSources;
import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;
import com.crosswalkdata.helix.pipelines.ServerRunScans;
import com.crosswalkdata.helix.pipelines.ServerRunScans.ScanException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Scans as runs of the server (CWDI-513), against a stand-in for Studio Pipelines' service that serves the engine
 * fixture's rows as Arrow: SQL gives DuckDB's answer, the request carries what the service needs, a scan that isn't
 * whole fails the query, and without the service scans go to the fallback.
 */
class ServerRunSourcesTest {

  private static final ObjectMapper JSON = new ObjectMapper();

  @TempDir static Path dir;
  static Fixture fx;
  static BufferAllocator allocator;
  static java.sql.Connection baseline;

  final List<ServerRunScans.Request> asked = new CopyOnWriteArrayList<>();
  final AtomicInteger closed = new AtomicInteger();
  final AtomicInteger fellBack = new AtomicInteger();
  volatile String mode = "normal";
  volatile boolean offered = true;
  QueryEngine engine;

  @BeforeAll
  static void fixture() throws Exception {
    allocator = new RootAllocator();
    fx = new Fixture(dir, 5_000);
    baseline = fx.baseline(allocator);
  }

  @AfterAll
  static void done() throws Exception {
    baseline.close();
    allocator.close();
  }

  @AfterEach
  void stop() {
    if (engine != null) engine.close();
  }

  QueryEngine engine() throws Exception {
    ServiceSources fallback = new ServiceSources() {
      @Override
      public ServiceScan open(com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog.Entry service,
                              ScanRequest request, BufferAllocator a) throws java.io.IOException {
        fellBack.incrementAndGet();
        return fx.sources.open(service, request, a);
      }
    };
    ServerRunSources sources = new ServerRunSources(() -> offered ? new Runs() : null, fallback, 1_000_000, 1L << 30,
        60, Duration.ofSeconds(20));
    engine = new QueryEngine(fx.catalog, sources, EngineSettings.defaults(Fixture.work("work-server-runs")).withSlots(2));
    return engine;
  }

  /** The stand-in for Studio Pipelines' scans: the fixture's rows of the asked columns, then the outcome. */
  final class Runs implements ServerRunScans {
    @Override
    public int version() {
      return VERSION;
    }

    @Override
    public Scan open(Request q) throws ScanException {
      asked.add(q);
      if (mode.equals("refused")) {
        throw new ScanException(ScanException.Reason.NOT_ALLOWED, "You don't have permission to run pipelines.");
      }
      return new Scan() {
        long rows;

        @Override
        public InputStream stream() throws ScanException {
          if (mode.equals("busy")) {
            throw new ScanException(ScanException.Reason.NO_WORKER, "No worker can take the scan now.");
          }
          try {
            JsonNode scan = JSON.readTree(q.scanJson());
            String name = q.service().substring(q.service().indexOf('.') + 1);
            List<String> columns = new ArrayList<>();
            scan.get("columns").forEach(c -> columns.add(c.get("name").asText()));
            Long limit = scan.get("limit").isNull() ? null : scan.get("limit").asLong();
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            try (BufferAllocator a = new RootAllocator();
                 ServiceScan s = fx.data.get(name).open(new ScanRequest("main", name, columns, List.of(), limit), a, 0)) {
              ArrowReader r = s.reader();
              ArrowStreamWriter w = new ArrowStreamWriter(r.getVectorSchemaRoot(), null, out);
              w.start();
              while (r.loadNextBatch()) {
                w.writeBatch();
                rows += r.getVectorSchemaRoot().getRowCount();
              }
              w.end();
            }
            return new ByteArrayInputStream(out.toByteArray());
          } catch (Exception e) {
            throw new ScanException(ScanException.Reason.FAILED, e.toString());
          }
        }

        @Override
        public Outcome finish() throws ScanException {
          if (mode.equals("limit")) {
            throw new ScanException(ScanException.Reason.LIMIT, "The scan reached its limit (maxRows).");
          }
          if (mode.equals("cut")) {
            // like Studio Pipelines: a cut outcome only for a scan that asked for one
            return new Outcome(rows, 1, "applied", q.scanJson().contains("\"cutAtRowLimit\":true"));
          }
          return new Outcome(mode.equals("miscount") ? rows + 1 : rows, 1, "applied");
        }

        @Override
        public void cancel() {
          close();
        }

        @Override
        public void close() {
          closed.incrementAndGet();
        }
      };
    }
  }

  List<List<String>> sql(String sql, String user) throws Exception {
    PlannedQuery plan = engine.prepare(sql, QueryContext.ALL);
    try (RunningQuery rq = engine.execute(plan, List.of(), allocator, null, 0, user)) {
      return Fixture.read(rq.result());
    }
  }

  @Test
  void sqlOverServerRunsGivesDuckDbsAnswer() throws Exception {
    engine();
    String q = "SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM orders GROUP BY region ORDER BY region";
    assertEquals(Fixture.baselineQuery(baseline, q), sql(q, "alice"));
    String j = "SELECT o.order_id, c.name FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
        + "WHERE o.quantity > 18 ORDER BY o.order_id LIMIT 50";
    assertEquals(Fixture.baselineQuery(baseline, j), sql(j, "alice"));
    ServerRunScans.Request first = asked.get(0);
    assertEquals("alice", first.user(), "the scan is a run of the querying user");
    assertEquals("main.orders", first.service());
    assertEquals("main", first.project());
    assertEquals("/public/main/orders.hpl", first.pipelinePath());
    assertEquals("1", first.version(), "the version the service pins");
    assertEquals("Output", first.step());
    assertEquals(60, first.maxSeconds());
    JsonNode scan = JSON.readTree(first.scanJson());
    assertEquals("alice", scan.get("owner").asText());
    assertEquals("main.orders", scan.get("service").asText());
    assertEquals(0, fellBack.get());
    assertTrue(closed.get() >= 3, "every scan is let go");
  }

  @Test
  void withoutTheServiceOrAUserScansGoToTheFallback() throws Exception {
    engine();
    offered = false;
    String q = "SELECT COUNT(*) FROM orders";
    assertEquals(Fixture.baselineQuery(baseline, q), sql(q, "alice"));
    assertEquals(1, fellBack.get());
    offered = true;
    sql(q, null);
    assertEquals(2, fellBack.get(), "a run of the server is always someone's");
    assertTrue(asked.isEmpty());
  }

  @Test
  void aServiceThatAllowsItGetsTheRowsUpToTheLimitWithAWarning() throws Exception {
    fx.data.put("orders_cut", fx.data.get("orders"));
    fx.publisher.publish(new com.crosswalkdata.helix.dataservices.catalog.Publisher.Request("main", "orders_cut", null,
        "/public/main/orders_cut.hpl", "1", "Output", List.of(new com.crosswalkdata.helix.dataservices.catalog
        .PipelineField("order_id", com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType.INTEGER,
        9, 0, true)), java.util.Map.of(), List.of(), List.of(), null, "test", null, null, "cut"));
    engine();
    mode = "cut";
    PlannedQuery plan = engine.prepare("SELECT COUNT(*) FROM orders_cut", QueryContext.ALL);
    try (RunningQuery rq = engine.execute(plan, List.of(), allocator, null, 0, "alice")) {
      Fixture.read(rq.result());
      assertTrue(rq.cutWarning().contains("main.orders_cut"), rq.cutWarning());
    }
    assertTrue(JSON.readTree(asked.get(0).scanJson()).path("cutAtRowLimit").asBoolean(), "asked for a cut result");
    // a service that doesn't allow it never asks, so the same answer is a whole scan
    asked.clear();
    plan = engine.prepare("SELECT COUNT(*) FROM orders", QueryContext.ALL);
    try (RunningQuery rq = engine.execute(plan, List.of(), allocator, null, 0, "alice")) {
      Fixture.read(rq.result());
      assertNull(rq.cutWarning());
    }
    assertFalse(JSON.readTree(asked.get(0).scanJson()).has("cutAtRowLimit"));
  }

  @Test
  void aScanThatIsntWholeFailsTheQuery() throws Exception {
    engine();
    for (String m : List.of("limit", "miscount")) {
      mode = m;
      EngineException e = assertThrows(EngineException.class, () -> sql("SELECT COUNT(*) FROM orders", "alice"), m);
      assertEquals(m.equals("limit") ? "HDS-ROW-LIMIT" : "HDS-SCAN-FAILED", e.code(), m);
      assertFalse(e.getMessage().isEmpty());
    }
  }

  /**
   * CWDI-620: a refusal with a known reason keeps its code, so the client gets 403 or a busy answer it can retry,
   * never an internal error. The words stay the service's.
   */
  @Test
  void aRefusedScanSaysWhy() throws Exception {
    engine();
    mode = "refused";
    EngineException e = assertThrows(EngineException.class, () -> sql("SELECT COUNT(*) FROM orders", "alice"));
    assertEquals("HDS-PERMISSION", e.code());
    assertEquals("HDS-PERMISSION: the scan of main.orders was refused as a run of the server: You don't have permission to run "
        + "pipelines.", e.getMessage());
    assertEquals(403, DataServicesResource.status(e.code()));

    mode = "busy";
    e = assertThrows(EngineException.class, () -> sql("SELECT COUNT(*) FROM orders", "alice"));
    assertEquals("HDS-BUSY", e.code());
    assertEquals("HDS-BUSY: the scan of main.orders found no free worker slot: No worker can take the scan now.",
        e.getMessage());
    jakarta.ws.rs.core.Response r = DataServicesResource.problem(e);
    assertEquals(503, r.getStatus());
    assertEquals("5", r.getHeaderString("Retry-After"));
  }

  @Test
  void theReasonsReadAsWords() {
    assertEquals("found no free worker slot: No worker can take the scan now.", ServerRunSources.RunFeed.words(
        new ScanException(ScanException.Reason.NO_WORKER, "No worker can take the scan now.")));
  }
}
