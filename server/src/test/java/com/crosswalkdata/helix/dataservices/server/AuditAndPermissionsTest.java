package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.catalog.Publisher;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.FileQueryHistory;
import com.crosswalkdata.helix.dataservices.engine.HistoryRedaction;
import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import com.crosswalkdata.helix.dataservices.flight.Caller;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * CWDI-498: the permission matrix (role x service x action) and the audit trail (one line per query, sign-in refusals,
 * publishes and unpublishes), on the server side with a stand-in server.
 */
class AuditAndPermissionsTest {

  @TempDir Path dir;
  FakeServer server;
  ServiceCatalog catalog;
  Publisher publisher;
  PlatformAccess access;
  PlatformSignIn signIn;
  DataServicesResource resource;

  /** The default roles of the manifest, as users: a Power User, a Report Author, an administrator. */
  static final Map<String, Set<String>> ROLES = Map.of(
      "power", Set.of(PlatformAccess.QUERY),
      "author", Set.of(),
      "admin", Set.of(PlatformAccess.QUERY, PlatformAccess.ADMIN));

  @BeforeEach
  void setUp() {
    server = new FakeServer(dir.resolve("plugin"), dir.resolve("repo"));
    catalog = new ServiceCatalog(new RepositoryDefinitionStore(server.repository(), server),
        new ProjectList(List.of("sales")));
    catalog.build();
    catalog.onChange(new PublishAudit(server));
    publisher = new Publisher(server.files, catalog, Clock.systemUTC());
    AccessAndSignInTest.publish(publisher, "orders", "/public/sales/orders.hpl");
    AccessAndSignInTest.publish(publisher, "targets", "/home/admin/targets.hpl");
    access = new PlatformAccess(server, catalog, Duration.ofSeconds(60), Clock.systemUTC());
    signIn = new PlatformSignIn(server, access);
    resource = new DataServicesResource(() -> server, () -> QueryHistory.NONE);
    for (var r : ROLES.entrySet()) {
      server.passwords.put(r.getKey(), r.getKey() + "-pw");
      server.permissions.put(r.getKey(), r.getValue());
    }
    // the definition files take the pipeline folder's sharing: everyone reads /public, only admin their home
    server.readable.put("power", Set.of("/public/sales/orders.hds"));
    server.readable.put("author", Set.of("/public/sales/orders.hds"));
    server.readable.put("admin", Set.of("/public/sales/orders.hds", "/home/admin/targets.hds"));
  }

  @Test
  void permissionMatrix() throws Exception {
    List<String> rows = new ArrayList<>();
    for (String user : List.of("power", "author", "admin")) {
      Optional<Caller> c = signIn.password(user, user + "-pw", "10.0.0.9");
      for (String service : List.of("orders", "targets")) {
        boolean sees = c.isPresent()
            && catalog.get("sales", service).map(e -> c.get().context().visible().test(e)).orElse(false);
        rows.add(user + " " + service + " query=" + sees);
      }
      rows.add(user + " connect-page=" + server.asUser(user, () -> resource.connection(null)).getStatus());
      rows.add(user + " history=" + server.asUser(user, () -> resource.history(null, 24, 10)).getStatus());
    }
    assertEquals(List.of(
        "power orders query=true", "power targets query=false", "power connect-page=200", "power history=403",
        "author orders query=false", "author targets query=false", "author connect-page=403", "author history=403",
        "admin orders query=true", "admin targets query=true", "admin connect-page=200", "admin history=200"), rows);
  }

  @Test
  void aRefusedSignInIsAudited() {
    assertTrue(signIn.password("author", "author-pw", "10.0.0.7").isEmpty());
    assertTrue(server.audits.contains("data-service-access REFUSED author | data services | sign-in from 10.0.0.7 "
        + "refused: no Query data services permission"), server.audits.toString());
  }

  /** As the server's own sign-in page: the name as typed, never the password. */
  @Test
  void aWrongPasswordIsAuditedWithoutThePassword() {
    server.audits.clear();
    assertTrue(signIn.password("power", "not-it", "10.0.0.8").isEmpty());
    assertTrue(signIn.password("nobody", "guess", "10.0.0.8").isEmpty());
    assertEquals(List.of(
        "data-service-access REFUSED power | data services | sign-in from 10.0.0.8 refused: wrong name or password",
        "data-service-access REFUSED nobody | data services | sign-in from 10.0.0.8 refused: wrong name or password"),
        server.audits);
    assertTrue(server.audits.stream().noneMatch(a -> a.contains("not-it") || a.contains("guess")));
  }

  @Test
  void withTheCacheOnPublishesAreStillAuditedAndDropTheServicesEntries() throws Exception {
    try (var allocator = new org.apache.arrow.memory.RootAllocator()) {
      var cache = new com.crosswalkdata.helix.dataservices.engine.ResultCache(
          new DataServicesAdminResourceTest.ThreeRows(),
          com.crosswalkdata.helix.dataservices.engine.ResultCache.Settings.defaults(dir.resolve("cache")), allocator,
          java.time.Clock.systemUTC());
      catalog.onChange(DataServicesRuntime.changes(new PublishAudit(server), cache));
      AccessAndSignInTest.publish(publisher, "returns", "/public/sales/returns.hpl");
      DataServicesAdminResourceTest.scan(cache, catalog, allocator, "returns");
      DataServicesAdminResourceTest.scan(cache, catalog, allocator, "orders");
      assertEquals(2, cache.stats().entries());
      server.audits.clear();
      AccessAndSignInTest.publish(publisher, "returns", "/public/sales/returns.hpl");
      assertEquals(1, cache.stats().entries(), "returns' entry went, orders' stayed");
      assertTrue(server.audits.get(0).startsWith("data-service-publish OK admin | sales.returns@1 | republished"),
          String.valueOf(server.audits));
      publisher.unpublish("sales", "orders");
      assertEquals(0, cache.stats().entries());
      assertTrue(server.audits.get(1).startsWith("data-service-unpublish OK"), String.valueOf(server.audits));
      cache.close();
    }
  }

  @Test
  void publishRepublishAndUnpublishAreAudited() {
    server.audits.clear();
    AccessAndSignInTest.publish(publisher, "returns", "/public/sales/returns.hpl");
    AccessAndSignInTest.publish(publisher, "returns", "/public/sales/returns.hpl");
    publisher.unpublish("sales", "returns");
    catalog.onPipelineDeleted("/public/sales/orders.hpl");
    assertEquals(List.of(
        "data-service-publish OK admin | sales.returns@1 | published from /public/sales/returns.hpl, step Output; "
            + "definition /public/sales/returns.hds",
        "data-service-publish OK admin | sales.returns@1 | republished from /public/sales/returns.hpl, step Output; "
            + "definition /public/sales/returns.hds",
        "data-service-unpublish OK system | sales.returns@1 | unpublished; definition /public/sales/returns.hds is gone",
        "data-service-unpublish OK system | sales.orders@1 | unpublished; definition /public/sales/orders.hds is gone"),
        server.audits);
  }

  @Test
  void oneAuditLinePerQueryWithoutValues() {
    server.audits.clear(); // the set-up's two publishes
    List<QueryHistory.Entry> kept = new ArrayList<>();
    QueryAudit audit = new QueryAudit(new QueryHistory() {
      @Override public void record(Entry e) { kept.add(e); }
      @Override public List<Entry> read(Instant f, Instant t, String u, int l) { return kept; }
    }, server);
    String sql = "SELECT * FROM orders WHERE ssn = '123-45-6789'";
    audit.record(new QueryHistory.Entry(42, "power", Instant.now(), 3, 120, 10, "OK", null, "-- plan", 0,
        List.of(new QueryHistory.Scan("sales.orders", 500, true, null, List.of(), 10L, 1, "v:7", "hit")), 4096,
        HistoryRedaction.sqlHash(sql)));
    audit.record(new QueryHistory.Entry(43, "power", Instant.now(), 0, 5, 0, "HDS-BUSY", "all 16 query slots are busy",
        null, 0, List.of(), 0, HistoryRedaction.sqlHash(sql)));
    audit.record(new QueryHistory.Entry(0, "power", Instant.now(), 0, 0, 0, "HDS-SQL-VALIDATE", "no table", null, 0,
        List.of(), 0, HistoryRedaction.sqlHash(sql)));
    assertEquals(3, kept.size(), "the history still gets every entry");
    assertEquals(3, server.audits.size());
    String hash = HistoryRedaction.sqlHash(sql);
    assertEquals("data-service-query OK power | sales.orders@v:7 | query=42 outcome=OK rows=10 bytes=4096 ms=120 "
        + "queueMs=3 cache=hit pushDown=[sales.orders: 1 filters, limit, 500 rows read] sql=" + hash,
        server.audits.get(0));
    assertTrue(server.audits.get(1).startsWith("data-service-query REFUSED power | data services | query=43 "
        + "outcome=HDS-BUSY"), server.audits.get(1));
    assertTrue(server.audits.get(2).startsWith("data-service-query FAILED power"), server.audits.get(2));
    assertTrue(server.audits.get(1).contains(" cache=none "), "no scans: none");
    for (String line : server.audits) assertFalse(line.contains("123-45-6789") || line.contains("SELECT"), line);
    assertTrue(hash.matches("sha256:[0-9a-f]{64}"));
  }

  @Test
  void theAuditKeepsWorkingWithTheFileHistory() throws Exception {
    server.audits.clear();
    QueryAudit audit = new QueryAudit(new FileQueryHistory(dir.resolve("history"), 30, Clock.systemUTC()), server);
    audit.record(new QueryHistory.Entry(1, "power", Instant.now(), 0, 1, 1, "OK", null, null, 0, List.of(), 8,
        "sha256:00"));
    QueryHistory.Entry back = audit.read(Instant.now().minusSeconds(60), Instant.now().plusSeconds(60), null, 5).get(0);
    assertEquals(8, back.bytes());
    assertEquals("sha256:00", back.sqlHash());
    assertEquals(1, server.audits.size());
  }
}
