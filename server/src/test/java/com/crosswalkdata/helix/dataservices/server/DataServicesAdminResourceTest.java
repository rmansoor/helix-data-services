package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.catalog.Publisher;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import com.crosswalkdata.helix.dataservices.engine.RunningQuery;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.core.Response;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** CWDI-501: the administrators' API behind Administration > Data services. */
class DataServicesAdminResourceTest {

  @TempDir Path dir;
  FakeServer server;
  ServiceCatalog catalog;
  final List<RunningQuery.Live> running = new ArrayList<>();
  final List<QueryHistory.Entry> history = new ArrayList<>();
  DataServicesAdminResource resource;
  static final ObjectMapper JSON = new ObjectMapper();

  @BeforeEach
  void setUp() {
    server = new FakeServer(dir.resolve("plugin"), dir.resolve("repo"));
    catalog = new ServiceCatalog(new RepositoryDefinitionStore(server.repository(), server),
        new ProjectList(List.of("sales")));
    catalog.build();
    catalog.onChange(new PublishAudit(server));
    Publisher publisher = new Publisher(server.files, catalog, Clock.systemUTC());
    AccessAndSignInTest.publish(publisher, "orders", "/public/sales/orders.hpl");
    AccessAndSignInTest.publish(publisher, "targets", "/home/ann/targets.hpl");
    running.add(new RunningQuery.Live(7, "ann", Instant.parse("2026-12-28T01:00:00Z"), List.of("sales.orders"),
        "scanning", 1200, 0, "SELECT * FROM orders WHERE region = '?'"));
    AdminActions.Queries queries = new AdminActions.Queries() {
      @Override public List<RunningQuery.Live> live() { return running; }
      @Override public Optional<RunningQuery.Live> cancel(long id) {
        Optional<RunningQuery.Live> q = running.stream().filter(x -> x.id() == id).findFirst();
        q.ifPresent(running::remove);
        return q;
      }
      @Override public int queued() { return 2; }
    };
    QueryHistory h = new QueryHistory() {
      @Override public void record(Entry e) { history.add(e); }
      @Override public List<Entry> read(Instant from, Instant to, String user, int limit) {
        return history.stream().filter(e -> user == null || user.equals(e.user())).limit(limit).toList();
      }
    };
    AdminActions admin = new AdminActions(catalog, new RepositoryDefinitionStore(server.repository(), server), queries,
        () -> h, server, () -> { });
    resource = new DataServicesAdminResource(() -> server, () -> admin);
    server.permissions.put("admin", Set.of(PlatformAccess.QUERY, PlatformAccess.ADMIN));
    server.permissions.put("power", Set.of(PlatformAccess.QUERY));
    server.audits.clear();
  }

  JsonNode json(Response r) throws Exception {
    assertEquals(200, r.getStatus(), String.valueOf(r.getEntity()));
    return JSON.readTree((String) r.getEntity());
  }

  @Test
  void onlyManagersMayUseThePage() throws Exception {
    for (String user : List.of("power", "nobody")) {
      assertEquals(403, server.asUser(user, () -> resource.overview()).getStatus(), user);
      assertEquals(403, server.asUser(user, () -> resource.unpublish("sales", "orders")).getStatus(), user);
      assertEquals(403, server.asUser(user, () -> resource.cancel(7)).getStatus(), user);
      assertEquals(403, server.asUser(user, () -> resource.history(null, null, null, 24, 10)).getStatus(), user);
    }
    assertEquals(2, catalog.list(null, null, e -> true).size(), "nothing was unpublished");
    assertEquals(1, running.size(), "nothing was cancelled");
    assertTrue(server.audits.isEmpty());
  }

  @Test
  void overviewListsEveryServiceAndRunningQueryWithoutValues() throws Exception {
    JsonNode o = json(server.asUser("admin", () -> resource.overview()));
    assertTrue(o.get("running").asBoolean());
    assertEquals(List.of("orders", "targets"), names(o.get("services")));
    JsonNode orders = o.get("services").get(0);
    assertEquals("admin", orders.get("owner").asText());
    assertEquals("1", orders.get("version").asText());
    assertEquals("/public/sales", orders.get("folder").asText());
    assertEquals(7, o.get("queries").get(0).get("id").asLong());
    assertEquals("SELECT * FROM orders WHERE region = '?'", o.get("queries").get(0).get("sql").asText());
    assertEquals(2, o.get("queued").asInt());
    assertFalse(o.get("cache").get("available").asBoolean());
    assertTrue(o.get("settings").has("file"));
  }

  /** A source of three empty rows, to fill the cache. */
  static final class ThreeRows implements com.crosswalkdata.helix.dataservices.engine.ServiceSources {
    int opens;

    @Override
    public com.crosswalkdata.helix.dataservices.engine.ServiceScan open(ServiceCatalog.Entry e,
        com.crosswalkdata.helix.dataservices.pushdown.ScanRequest r, org.apache.arrow.memory.BufferAllocator a) {
      opens++;
      var schema = com.crosswalkdata.helix.dataservices.engine.ArrowTypes.sourceSchema(e.definition(), r.columns());
      var stats = new com.crosswalkdata.helix.dataservices.engine.ServiceScan.Stats();
      var reader = new org.apache.arrow.vector.ipc.ArrowReader(a) {
        boolean done;
        @Override public boolean loadNextBatch() throws java.io.IOException {
          if (done) { stats.finished = true; return false; }
          done = true;
          var root = getVectorSchemaRoot();
          root.allocateNew();
          root.setRowCount(3);
          return true;
        }
        @Override public long bytesRead() { return 0; }
        @Override protected void closeReadSource() { }
        @Override protected org.apache.arrow.vector.types.pojo.Schema readSchema() { return schema; }
      };
      return new com.crosswalkdata.helix.dataservices.engine.ServiceScan() {
        @Override public org.apache.arrow.vector.ipc.ArrowReader reader() { return reader; }
        @Override public void cancel() { }
        @Override public Stats stats() { return stats; }
        @Override public void close() {
          try {
            reader.close();
          } catch (java.io.IOException ignored) {
            // nothing to free
          }
        }
      };
    }
  }

  /** Runs one scan of {@code name} through the cache, to the end. */
  static void scan(com.crosswalkdata.helix.dataservices.engine.ResultCache cache, ServiceCatalog catalog,
                   org.apache.arrow.memory.BufferAllocator a, String name) throws Exception {
    ServiceCatalog.Entry e = catalog.get("sales", name).orElseThrow();
    try (var s = cache.open(e, new com.crosswalkdata.helix.dataservices.pushdown.ScanRequest("sales", name,
        List.of("id"), List.of(), null), a)) {
      while (s.reader().loadNextBatch()) {
        // read it all
      }
    }
  }

  @Test
  void anAdminSeesAndClearsTheCacheAndEachClearIsAudited() throws Exception {
    try (var allocator = new org.apache.arrow.memory.RootAllocator()) {
      ThreeRows source = new ThreeRows();
      var cache = new com.crosswalkdata.helix.dataservices.engine.ResultCache(source,
          com.crosswalkdata.helix.dataservices.engine.ResultCache.Settings.defaults(dir.resolve("cache")), allocator,
          Clock.systemUTC());
      AdminActions admin = new AdminActions(catalog, new RepositoryDefinitionStore(server.repository(), server),
          new AdminActions.Queries() {
            @Override public List<RunningQuery.Live> live() { return List.of(); }
            @Override public Optional<RunningQuery.Live> cancel(long id) { return Optional.empty(); }
            @Override public int queued() { return 0; }
          }, () -> null, server, () -> { }, cache);
      resource = new DataServicesAdminResource(() -> server, () -> admin);
      scan(cache, catalog, allocator, "orders");
      scan(cache, catalog, allocator, "orders");
      scan(cache, catalog, allocator, "targets");
      assertEquals(2, source.opens, "the second scan of orders came from the cache");

      JsonNode c = json(server.asUser("admin", () -> resource.overview())).get("cache");
      assertTrue(c.get("available").asBoolean());
      assertEquals(2, c.get("entries").asInt());
      assertEquals(1, c.get("hits").asInt());
      assertEquals(2, c.get("misses").asInt());
      assertEquals(600, c.get("defaultTtlSeconds").asInt());
      assertEquals(1, c.get("services").get("sales.orders").get("entries").asInt());
      assertTrue(c.get("bytes").asLong() > 0);

      assertEquals(403, server.asUser("power", () -> resource.clearCache(null, null)).getStatus());
      assertEquals(400, server.asUser("admin", () -> resource.clearCache("sales", null)).getStatus());
      assertTrue(server.audits.isEmpty());

      JsonNode one = json(server.asUser("admin", () -> resource.clearCache("sales", "orders")));
      assertEquals(1, one.get("entries").asInt());
      assertTrue(server.audits.get(0).startsWith("data-service-cache-clear OK admin | sales.orders | cleared the "
          + "result cache: 1 entry, "), server.audits.get(0));
      JsonNode all = json(server.asUser("admin", () -> resource.clearCache(null, null)));
      assertEquals(1, all.get("entries").asInt(), "targets was left");
      assertTrue(server.audits.get(1).startsWith("data-service-cache-clear OK admin | all services | cleared the "
          + "result cache: 1 entry, "), server.audits.get(1));
      assertEquals(0, json(server.asUser("admin", () -> resource.overview())).get("cache").get("entries").asInt());
      cache.close();
    }
  }

  @Test
  void clearingWithTheCacheOffSaysSo() throws Exception {
    assertEquals(409, server.asUser("admin", () -> resource.clearCache(null, null)).getStatus());
    assertTrue(server.audits.isEmpty());
  }

  @Test
  void anAdminCancelsAnotherUsersQueryAndItIsAudited() throws Exception {
    JsonNode r = json(server.asUser("admin", () -> resource.cancel(7)));
    assertEquals("ann", r.get("user").asText());
    assertTrue(running.isEmpty());
    assertEquals(List.of("data-service-cancel OK admin | sales.orders | cancelled query 7 of ann"), server.audits);
    assertEquals(404, server.asUser("admin", () -> resource.cancel(7)).getStatus());
  }

  @Test
  void anAdminUnpublishesAndTheAuditNamesThem() throws Exception {
    json(server.asUser("admin", () -> resource.unpublish("sales", "targets")));
    assertEquals(List.of("orders"), names(json(server.asUser("admin", () -> resource.overview())).get("services")));
    assertEquals(1, server.audits.size(), server.audits.toString());
    assertTrue(server.audits.get(0).startsWith("data-service-unpublish OK admin | sales.targets@1 | "),
        server.audits.toString());
    assertEquals(404, server.asUser("admin", () -> resource.unpublish("sales", "targets")).getStatus());
  }

  @Test
  void historyFiltersByUserServiceAndOutcome() throws Exception {
    QueryHistory.Scan orders = new QueryHistory.Scan("sales.orders", 1, true, null, List.of(), null, 0, "1");
    QueryHistory.Scan targets = new QueryHistory.Scan("sales.targets", 1, true, null, List.of(), null, 0, "1");
    history.add(new QueryHistory.Entry(1, "ann", Instant.now(), 0, 5, 1, "OK", null, "p", 0, List.of(orders)));
    history.add(new QueryHistory.Entry(2, "ann", Instant.now(), 0, 5, 0, "HDS-BUSY", "busy", null, 0, List.of(targets)));
    history.add(new QueryHistory.Entry(3, "bob", Instant.now(), 0, 5, 1, "OK", null, "p", 0, List.of(targets)));
    assertEquals(List.of(1L, 2L, 3L), ids(server.asUser("admin", () -> resource.history(null, null, null, 24, 10))));
    assertEquals(List.of(1L, 2L), ids(server.asUser("admin", () -> resource.history("ann", null, null, 24, 10))));
    assertEquals(List.of(2L, 3L), ids(server.asUser("admin",
        () -> resource.history(null, "SALES.TARGETS", null, 24, 10))));
    assertEquals(List.of(2L), ids(server.asUser("admin", () -> resource.history(null, null, "errors", 24, 10))));
    assertEquals(List.of(1L, 3L), ids(server.asUser("admin", () -> resource.history(null, null, "OK", 24, 10))));
    assertEquals(400, server.asUser("admin", () -> resource.history(null, null, null, 0, 10)).getStatus());
  }

  @Test
  void withTheEndpointOffThePageStillShowsSettings() throws Exception {
    DataServicesAdminResource off = new DataServicesAdminResource(() -> server, () -> null);
    JsonNode o = json(server.asUser("admin", off::overview));
    assertFalse(o.get("running").asBoolean());
    assertFalse(o.has("services"));
    assertTrue(o.get("settings").has("flightEnabled"));
    assertEquals(409, server.asUser("admin", () -> off.cancel(7)).getStatus());
  }

  List<String> names(JsonNode services) {
    List<String> out = new ArrayList<>();
    services.forEach(s -> out.add(s.get("name").asText()));
    return out;
  }

  List<Long> ids(Response r) throws Exception {
    List<Long> out = new ArrayList<>();
    json(r).get("queries").forEach(q -> out.add(q.get("queryId").asLong()));
    return out;
  }
}
