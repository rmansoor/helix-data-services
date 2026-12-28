package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.engine.EngineSettings;
import com.crosswalkdata.helix.dataservices.engine.Fixture;
import com.crosswalkdata.helix.dataservices.engine.GeneratedData;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** CWDI-496: the REST query endpoints: permission, problem details, streaming, cancel and its audit. */
class RestResourceTest {

  @TempDir Path dir;
  FakeServer server;
  Fixture fx;
  QueryEngine engine;
  RootAllocator allocator;
  DataServicesResource resource;
  final List<QueryHistory.Entry> history = new CopyOnWriteArrayList<>();
  static final ObjectMapper JSON = new ObjectMapper();

  @BeforeEach
  void setUp() throws Exception {
    server = new FakeServer(dir.resolve("plugin"), dir.resolve("repo"));
    server.permissions.put("ann", Set.of(PlatformAccess.QUERY));
    server.permissions.put("bob", Set.of(PlatformAccess.QUERY));
    server.permissions.put("root", Set.of(PlatformAccess.QUERY, PlatformAccess.ADMIN));
    allocator = new RootAllocator();
    fx = new Fixture(dir, 1_000);
    engine = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(dir.resolve("work")).withSlots(4));
    engine.history(new QueryHistory() {
      @Override public void record(Entry e) { history.add(e); }
      @Override public List<Entry> read(Instant f, Instant t, String u, int l) { return history; }
    });
    RestQueries rest = new RestQueries(engine, fx.catalog, u -> QueryContext.ALL, allocator);
    resource = new DataServicesResource(() -> server, () -> null, () -> rest);
    server.audits.clear();
  }

  @AfterEach
  void tearDown() {
    engine.close();
    allocator.close();
  }

  static byte[] body(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  static JsonNode problem(Response r, int status, String code) throws Exception {
    assertEquals(status, r.getStatus(), String.valueOf(r.getEntity()));
    assertEquals(DataServicesResource.PROBLEM, r.getMediaType().toString());
    JsonNode n = JSON.readTree((String) r.getEntity());
    assertEquals(code, n.path("code").asText(), n.toString());
    assertEquals(status, n.path("status").asInt());
    assertTrue(n.path("type").asText().startsWith("urn:helix:data-services:"));
    return n;
  }

  static String stream(Response r) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    ((StreamingOutput) r.getEntity()).write(out);
    return out.toString(StandardCharsets.UTF_8);
  }

  @Test
  void everyEndpointNeedsQueryDataServices() throws Exception {
    problem(server.asUser("eve", () -> resource.query(body("{\"sql\":\"SELECT 1\"}"), null, null)), 403,
        "HDS-PERMISSION");
    problem(server.asUser("eve", () -> resource.explain(body("{\"sql\":\"SELECT 1\"}"))), 403, "HDS-PERMISSION");
    problem(server.asUser("eve", () -> resource.cancel(1)), 403, "HDS-PERMISSION");
    problem(server.asUser("eve", () -> resource.services()), 403, "HDS-PERMISSION");
    problem(server.asUser("eve", () -> resource.service("main", "orders")), 403, "HDS-PERMISSION");
    assertTrue(history.isEmpty(), "nothing ran");
  }

  @Test
  void aQueryStreamsNdjsonByDefaultWithItsIdInAHeader() throws Exception {
    Response r = server.asUser("ann", () -> resource.query(body("{\"sql\":\"SELECT region, COUNT(*) AS n FROM "
        + "orders GROUP BY region ORDER BY region\"}"), null, null));
    assertEquals(200, r.getStatus());
    assertTrue(r.getMediaType().toString().startsWith("application/x-ndjson"));
    assertNotNull(r.getHeaderString(RestQueries.QUERY_ID_HEADER));
    String[] lines = stream(r).split("\n");
    assertTrue(JSON.readTree(lines[lines.length - 1]).path("end").asBoolean());
    assertEquals("ann", history.get(history.size() - 1).user());
  }

  @Test
  void csvAndArrowAreChosenByAccept() throws Exception {
    Response csv = server.asUser("ann", () -> resource.query(body("{\"sql\":\"SELECT COUNT(*) AS n FROM orders\"}"),
        "text/csv", null));
    assertTrue(csv.getMediaType().toString().startsWith("text/csv"));
    assertEquals("n\r\n1000\r\n", stream(csv));
    Response arrow = server.asUser("ann", () -> resource.query(body("{\"sql\":\"SELECT 1 AS x\"}"),
        "application/vnd.apache.arrow.stream", null));
    assertEquals("application/vnd.apache.arrow.stream", arrow.getMediaType().toString());
    assertTrue(stream(arrow).length() > 0);
    problem(server.asUser("ann", () -> resource.query(body("{\"sql\":\"SELECT 1\"}"), "application/xml", null)),
        406, "HDS-REQUEST");
  }

  @Test
  void errorsBeforeTheResultAreProblemDetails() throws Exception {
    problem(server.asUser("ann", () -> resource.query(body("{\"nosql\":1}"), null, null)), 400, "HDS-REQUEST");
    JsonNode n = problem(server.asUser("ann", () -> resource.query(body("{\"sql\":\"SELECT nope FROM orders\"}"),
        null, null)), 400, "HDS-SQL-VALIDATE");
    assertFalse(n.path("detail").asText().startsWith("HDS-"), "the code is not repeated in the detail");
    problem(server.asUser("ann", () -> resource.query(body("{\"sql\":\"SELECT region FROM orders WHERE quantity > ?\",\"parameters\":[]}"), null,
        null)), 400, "HDS-SQL-PARAMETERS");
  }

  @Test
  void servicesAndOneServiceAndAnUnknownOne() throws Exception {
    Response all = server.asUser("ann", () -> resource.services());
    assertEquals(2, JSON.readTree((String) all.getEntity()).path("services").size());
    Response one = server.asUser("ann", () -> resource.service("main", "orders"));
    assertEquals("orders", JSON.readTree((String) one.getEntity()).path("name").asText());
    problem(server.asUser("ann", () -> resource.service("main", "nope")), 404, "HDS-NOT-FOUND");
  }

  @Test
  void explainIsAPostSoTheSqlNeverLandsInAUrl() throws Exception {
    Response r = server.asUser("ann", () -> resource.explain(body("{\"sql\":\"SELECT region FROM orders WHERE "
        + "quantity > 3\"}")));
    assertEquals(200, r.getStatus());
    assertTrue(JSON.readTree((String) r.getEntity()).path("plan").asText().contains("orders"));
  }

  @Test
  void cancelIsForTheCallersOwnQueryOrAManagerAndIsAudited() throws Exception {
    fx.data.put("orders", GeneratedData.orders(5_000_000).throttle(200));
    Response r = server.asUser("ann", () -> resource.query(body("{\"sql\":\"SELECT order_id FROM orders\"}"), null,
        null));
    long id = Long.parseLong(r.getHeaderString(RestQueries.QUERY_ID_HEADER));
    problem(server.asUser("bob", () -> resource.cancel(id)), 404, "HDS-NOT-FOUND");
    assertTrue(server.audits.isEmpty());
    Response c = server.asUser("root", () -> resource.cancel(id));
    assertEquals(200, c.getStatus());
    assertTrue(server.audits.get(0).startsWith("data-service-cancel OK root | main.orders | cancelled query " + id
        + " of ann"), server.audits.get(0));
    String[] lines = stream(r).split("\n");
    assertEquals("HDS-CANCELLED", JSON.readTree(lines[lines.length - 1]).path("error").path("code").asText());
  }

  @Test
  void withTheEndpointOffEveryCallSaysSo() throws Exception {
    DataServicesResource off = new DataServicesResource(() -> server, () -> null, () -> null);
    problem(server.asUser("ann", () -> off.query(body("{\"sql\":\"SELECT 1\"}"), null, null)), 409, "HDS-OFF");
    problem(server.asUser("ann", off::services), 409, "HDS-OFF");
  }
}
