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
