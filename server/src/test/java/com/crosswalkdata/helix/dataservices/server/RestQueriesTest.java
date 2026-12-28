package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.EngineException;
import com.crosswalkdata.helix.dataservices.engine.EngineSettings;
import com.crosswalkdata.helix.dataservices.engine.Fixture;
import com.crosswalkdata.helix.dataservices.engine.GeneratedData;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import com.crosswalkdata.helix.dataservices.engine.ServiceScan;
import com.crosswalkdata.helix.dataservices.engine.ServiceSources;
import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** CWDI-496: the REST query API's logic, over the engine fixture. */
class RestQueriesTest {

  @TempDir Path dir;
  Fixture fx;
  QueryEngine engine;
  BufferAllocator allocator;
  RestQueries rest;
  final List<QueryHistory.Entry> history = new CopyOnWriteArrayList<>();
  /** Who each scan ran as. */
  final List<String> scannedAs = new CopyOnWriteArrayList<>();
  static final ObjectMapper JSON = new ObjectMapper();

  static final String BY_REGION = "SELECT region, COUNT(*) AS n FROM orders WHERE order_date >= ? AND quantity > ? "
      + "GROUP BY region ORDER BY region";

  @BeforeEach
  void setUp() throws Exception {
    allocator = new RootAllocator();
    fx = new Fixture(dir, 200_000);
    ServiceSources asCaller = new ServiceSources() {
      @Override
      public ServiceScan open(ServiceCatalog.Entry e, ScanRequest r, BufferAllocator a) throws IOException {
        return open(e, r, a, null);
      }

      @Override
      public ServiceScan open(ServiceCatalog.Entry e, ScanRequest r, BufferAllocator a, String user)
          throws IOException {
        scannedAs.add(String.valueOf(user));
        return fx.sources.open(e, r, a);
      }
    };
    engine = new QueryEngine(fx.catalog, asCaller, EngineSettings.defaults(dir.resolve("work")).withSlots(4));
    engine.history(new QueryHistory() {
      @Override public void record(Entry e) { history.add(e); }
      @Override public List<Entry> read(Instant f, Instant t, String u, int l) { return history; }
    });
    // ann sees everything; nobody sees nothing (no service they may read)
    rest = new RestQueries(engine, fx.catalog, user -> "nobody".equals(user)
        ? new QueryContext("main", e -> false, "none") : QueryContext.ALL, allocator);
  }

  @AfterEach
  void tearDown() {
    engine.close();
    allocator.close();
  }

  static byte[] body(String json) {
    return json.getBytes(StandardCharsets.UTF_8);
  }

  static final String REQUEST = "{\"sql\":\"" + BY_REGION + "\",\"parameters\":[{\"type\":\"DATE\",\"value\":"
      + "\"2021-06-01\"},{\"type\":\"INTEGER\",\"value\":2}]}";

  String run(String request, RestQueries.Format f) throws IOException {
    RestQueries.Started s = rest.start("ann", RestQueries.parse(body(request)));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    RestQueries.Outcome o = rest.write(s, f, out);
    assertTrue(o.ok(), String.valueOf(o));
    return out.toString(StandardCharsets.UTF_8);
  }

  // ------------------------------------------------------------------ request

  @Test
  void parametersAreTypedAndPositional() {
    RestQueries.Request r = RestQueries.parse(body("{\"sql\":\"SELECT 1\",\"parameters\":["
        + "{\"type\":\"DATE\",\"value\":\"2026-01-01\"},{\"type\":\"DECIMAL(10,2)\",\"value\":\"12.50\"},"
        + "{\"type\":\"BIGINT\",\"value\":\"9000000000\"},{\"type\":\"VARCHAR\",\"value\":42},"
        + "{\"type\":\"BOOLEAN\",\"value\":\"true\"},{\"type\":\"INTEGER\",\"value\":null},"
        + "\"plain\",7,1.5,false],\"maxRows\":10,\"project\":\"sales\"}"));
    assertEquals(List.of(LocalDate.of(2026, 1, 1), new BigDecimal("12.50"), 9_000_000_000L, "42", true),
        r.parameters().subList(0, 5));
    assertNull(r.parameters().get(5));
    assertEquals(List.of("plain", 7L, new BigDecimal("1.5"), false), r.parameters().subList(6, 10));
    assertEquals(10, r.maxRows());
    assertEquals("sales", r.project());
  }

  @Test
  void aBadRequestNamesThePositionNeverTheValue() {
    RestQueries.BadRequest e = assertThrows(RestQueries.BadRequest.class, () -> RestQueries.parse(body(
        "{\"sql\":\"SELECT ?\",\"parameters\":[{\"type\":\"DATE\",\"value\":\"secret-123\"}]}")));
    assertEquals("parameter 1: the value is not a valid DATE", e.getMessage());
    assertThrows(RestQueries.BadRequest.class, () -> RestQueries.parse(body("{\"parameters\":[]}")));
    assertThrows(RestQueries.BadRequest.class, () -> RestQueries.parse(body("{\"sql\":\"x\",\"maxRows\":-1}")));
    assertThrows(RestQueries.BadRequest.class, () -> RestQueries.parse(body("not json")));
    assertTrue(assertThrows(RestQueries.BadRequest.class, () -> RestQueries.parse(body(
        "{\"sql\":\"x\",\"file\":\"/etc/passwd\"}"))).getMessage().startsWith("unknown field file"));
    assertThrows(RestQueries.BadRequest.class, () -> RestQueries.parse(body(
        "{\"sql\":\"x\",\"parameters\":[{\"type\":\"DATE\",\"value\":\"2026-01-01\",\"path\":\"x\"}]}")));
    assertTrue(assertThrows(RestQueries.BadRequest.class, () -> RestQueries.parse(body(
        "{\"sql\":\"x\",\"parameters\":[{\"type\":\"GEOMETRY\",\"value\":1}]}"))).getMessage().contains("GEOMETRY"));
  }

  @Test
  void acceptPicksTheFormat() {
    assertEquals(RestQueries.Format.NDJSON, RestQueries.Format.of(null).orElseThrow());
    assertEquals(RestQueries.Format.NDJSON, RestQueries.Format.of("*/*").orElseThrow());
    assertEquals(RestQueries.Format.CSV, RestQueries.Format.of("text/csv;q=0.9, */*").orElseThrow());
    assertEquals(RestQueries.Format.ARROW, RestQueries.Format.of("application/vnd.apache.arrow.stream")
        .orElseThrow());
    assertTrue(RestQueries.Format.of("application/xml").isEmpty());
  }

  // ------------------------------------------------------------------ formats

  @Test
  void ndjsonHasTheColumnsFirstOneArrayPerRowAndAnEndLast() throws Exception {
    String[] lines = run(REQUEST, RestQueries.Format.NDJSON).split("\n");
    JsonNode head = JSON.readTree(lines[0]);
    assertTrue(head.path("queryId").asLong() > 0);
    assertEquals("region", head.path("columns").get(0).path("name").asText());
    assertEquals("VARCHAR", head.path("columns").get(0).path("type").asText());
    assertEquals("BIGINT", head.path("columns").get(1).path("type").asText());
    JsonNode last = JSON.readTree(lines[lines.length - 1]);
    assertTrue(last.path("end").asBoolean(), lines[lines.length - 1]);
    assertEquals(lines.length - 2, last.path("rows").asLong());
    JsonNode row = JSON.readTree(lines[1]);
    assertTrue(row.isArray() && row.get(1).isNumber(), lines[1]);
    assertEquals(List.of("ann"), scannedAs.stream().distinct().toList(), "the scan ran as the caller");
  }

  @Test
  void theThreeFormatsCarryTheSameRows() throws Exception {
    String[] nd = run(REQUEST, RestQueries.Format.NDJSON).split("\n");
    List<String> fromJson = new ArrayList<>();
    for (int i = 1; i < nd.length - 1; i++) {
      JsonNode r = JSON.readTree(nd[i]);
      fromJson.add((r.get(0).isNull() ? "" : r.get(0).asText()) + "," + r.get(1).asLong());
    }
    String[] csv = run(REQUEST, RestQueries.Format.CSV).split("\r\n");
    assertEquals("region,n", csv[0]);
    assertEquals(fromJson, List.of(csv).subList(1, csv.length));

    RestQueries.Started s = rest.start("ann", RestQueries.parse(body(REQUEST)));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    rest.write(s, RestQueries.Format.ARROW, out);
    List<String> fromArrow = new ArrayList<>();
    try (ArrowStreamReader r = new ArrowStreamReader(new ByteArrayInputStream(out.toByteArray()), allocator)) {
      while (r.loadNextBatch()) {
        var root = r.getVectorSchemaRoot();
        for (int i = 0; i < root.getRowCount(); i++) {
          Object region = root.getVector(0).getObject(i);
          fromArrow.add((region == null ? "" : region.toString()) + "," + root.getVector(1).getObject(i));
        }
      }
    }
    assertEquals(fromJson, fromArrow);
  }

  @Test
  void textValuesAreIsoAndCsvQuotesWhatItMust() throws Exception {
    String[] lines = run("{\"sql\":\"SELECT order_date, CAST(order_date AS TIMESTAMP) AS ts, 'a,\\\"b\\\"' AS q, "
        + "amount FROM orders WHERE order_id = 1\"}", RestQueries.Format.CSV).split("\r\n");
    String[] cells = lines[1].split(",", 3);
    assertTrue(cells[0].matches("\\d{4}-\\d{2}-\\d{2}"), lines[1]);
    assertTrue(cells[1].matches("\\d{4}-\\d{2}-\\d{2}T00:00(:00)?"), lines[1]);
    assertTrue(cells[2].startsWith("\"a,\"\"b\"\"\","), lines[1]);
  }

  // ------------------------------------------------------------------ failures

  @Test
  void aFailureMidwayEndsEachFormatWithAnErrorNeverAShortResult() throws Exception {
    // 30 batches of rows; the worker is lost after 20, well after the result has started
    fx.data.put("orders", GeneratedData.orders(2_000_000));
    fx.failAfter.put("orders", 20);
    String all = "{\"sql\":\"SELECT order_id, region FROM orders\"}";

    String[] nd = run2(all, RestQueries.Format.NDJSON).split("\n");
    JsonNode last = JSON.readTree(nd[nd.length - 1]);
    assertEquals("HDS-SCAN-FAILED", last.path("error").path("code").asText(), nd[nd.length - 1]);
    assertFalse(last.has("end"));

    RestQueries.Started s = rest.start("ann", RestQueries.parse(body(all)));
    RestQueries.Outcome o = rest.write(s, RestQueries.Format.CSV, new ByteArrayOutputStream());
    assertEquals("HDS-SCAN-FAILED", o.code());
    assertTrue(RestQueries.status(o, s.query().id).startsWith("error; code=HDS-SCAN-FAILED; rows="),
        RestQueries.status(o, s.query().id));

    RestQueries.Started a = rest.start("ann", RestQueries.parse(body(all)));
    ByteArrayOutputStream arrow = new ByteArrayOutputStream();
    RestQueries.Outcome ao = rest.write(a, RestQueries.Format.ARROW, arrow);
    assertEquals("HDS-SCAN-FAILED", ao.code());
    long read = 0;
    try (ArrowStreamReader r = new ArrowStreamReader(new ByteArrayInputStream(arrow.toByteArray()), allocator)) {
      long[] n = {0};
      IOException e = assertThrows(IOException.class, () -> {
        while (r.loadNextBatch()) n[0] += r.getVectorSchemaRoot().getRowCount();
      }, "a reader must not take the rows so far for the whole result");
      read = n[0];
    }
    assertTrue(read > 0, "rows came before the failure");

    assertEquals(3, history.stream().filter(h -> h.outcome().equals("HDS-SCAN-FAILED")).count(),
        "every failure is in the history");
  }

  @Test
  void aResultCutAtARowLimitEndsWithAWarning() throws Exception {
    fx.cutAt.put("orders", 250L);
    String all = "{\"sql\":\"SELECT order_id FROM orders ORDER BY order_id\"}";
    String[] nd = run2(all, RestQueries.Format.NDJSON).split("\n");
    JsonNode last = JSON.readTree(nd[nd.length - 1]);
    assertTrue(last.path("end").asBoolean(), nd[nd.length - 1]);
    assertEquals(250, last.path("rows").asLong());
    assertEquals("WARN-ROW-LIMIT", last.path("warning").path("code").asText());
    assertTrue(last.path("warning").path("message").asText().contains("main.orders stopped at its row limit"));

    RestQueries.Started s = rest.start("ann", RestQueries.parse(body(all)));
    RestQueries.Outcome o = rest.write(s, RestQueries.Format.CSV, new ByteArrayOutputStream());
    assertTrue(o.ok() && o.warned());
    assertEquals("end; warning=WARN-ROW-LIMIT; rows=250; queryId=" + s.query().id, RestQueries.status(o, s.query().id));
    assertEquals(2, history.stream().filter(h -> h.outcome().equals("WARN-ROW-LIMIT")).count());
    fx.cutAt.remove("orders");
  }

  String run2(String request, RestQueries.Format f) throws IOException {
    RestQueries.Started s = rest.start("ann", RestQueries.parse(body(request)));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    rest.write(s, f, out);
    return out.toString(StandardCharsets.UTF_8);
  }

  @Test
  void errorsBeforeTheResultAreThrownAndInTheHistoryWithoutLiterals() {
    EngineException e = assertThrows(EngineException.class, () -> rest.start("ann", RestQueries.parse(body(
        "{\"sql\":\"SELECT * FROM nowhere WHERE ssn = '123-45-6789'\"}"))));
    assertTrue(e.code().startsWith("HDS-SQL"), e.code());
    QueryHistory.Entry h = history.get(history.size() - 1);
    assertEquals(e.code(), h.outcome());
    assertTrue(h.sqlHash().startsWith("sha256:"));
    assertFalse(String.valueOf(h).contains("123-45-6789"), String.valueOf(h));
  }

  @Test
  void theHistoryKeepsThePlanWithoutValuesAndTheSqlOnlyAsAHash() throws Exception {
    run("{\"sql\":\"SELECT COUNT(*) FROM orders WHERE region = 'secret-region' AND quantity > ?\","
        + "\"parameters\":[987654]}", RestQueries.Format.NDJSON);
    QueryHistory.Entry h = history.get(history.size() - 1);
    assertEquals("OK", h.outcome());
    assertEquals("ann", h.user());
    assertFalse(String.valueOf(h).contains("secret-region"), String.valueOf(h));
    assertFalse(String.valueOf(h).contains("987654"), String.valueOf(h));
  }

  // ------------------------------------------------------------------ services, explain, cancel

  @Test
  void servicesAreThoseTheCallerMayQuery() throws Exception {
    List<String> names = rest.services("ann").stream().map(m -> m.get("project") + "." + m.get("name")).toList();
    assertEquals(List.of("main.customers", "main.orders"), names);
    assertEquals("order_id", ((List<?>) rest.service("ann", "main", "orders").orElseThrow().get("columns")).stream()
        .map(c -> ((java.util.Map<?, ?>) c).get("name")).findFirst().orElseThrow());
    assertTrue(rest.services("nobody").isEmpty());
    assertTrue(rest.service("nobody", "main", "orders").isEmpty(), "the same answer as for no service at all");
    EngineException e = assertThrows(EngineException.class, () -> rest.start("nobody", RestQueries.parse(body(
        "{\"sql\":\"SELECT COUNT(*) FROM orders\"}"))));
    assertTrue(e.code().startsWith("HDS-SQL"), e.code());
  }

  @Test
  void explainPlansWithoutRunning() {
    String plan = rest.explain("ann", "SELECT region FROM orders WHERE quantity > 3", null);
    assertTrue(plan.toLowerCase().contains("orders"), plan);
    assertTrue(scannedAs.isEmpty(), "nothing ran");
  }

  @Test
  void aCallerCancelsTheirOwnQueryOnlyAndAManagerAnyone() throws Exception {
    fx.data.put("orders", GeneratedData.orders(5_000_000).throttle(200));
    RestQueries.Started s = rest.start("ann", RestQueries.parse(body("{\"sql\":\"SELECT order_id FROM orders\"}")));
    long id = s.query().id;
    assertTrue(rest.cancel("bob", id, false).isEmpty(), "not bob's");
    assertTrue(rest.cancel("ann", id + 1000, false).isEmpty());
    assertTrue(rest.cancel("ann", id, false).isPresent());
    String[] nd;
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    rest.write(s, RestQueries.Format.NDJSON, out);
    nd = out.toString(StandardCharsets.UTF_8).split("\n");
    assertEquals("HDS-CANCELLED", JSON.readTree(nd[nd.length - 1]).path("error").path("code").asText(),
        nd[nd.length - 1]);

    RestQueries.Started t = rest.start("ann", RestQueries.parse(body("{\"sql\":\"SELECT order_id FROM orders\"}")));
    assertTrue(rest.cancel("admin", t.query().id, true).isPresent(), "a manager cancels anyone's");
    rest.write(t, RestQueries.Format.CSV, new ByteArrayOutputStream());
  }

  @Test
  void maxRowsReturnsExactlyThatMany() throws Exception {
    String[] nd = run("{\"sql\":\"SELECT order_id FROM orders\",\"maxRows\":5}", RestQueries.Format.NDJSON)
        .split("\n");
    assertEquals(7, nd.length);
    assertEquals(5, JSON.readTree(nd[6]).path("rows").asLong());
  }
}
