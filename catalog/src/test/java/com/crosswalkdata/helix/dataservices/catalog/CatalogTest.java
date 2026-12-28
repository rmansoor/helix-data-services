package com.crosswalkdata.helix.dataservices.catalog;

import static org.junit.jupiter.api.Assertions.*;

import com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CatalogTest {
  @TempDir Path repo;
  CountingStore store;
  ProjectList projects;
  ServiceCatalog catalog;
  Publisher publisher;

  /** Counts every read, and fails on any path that is not a definition file (a pipeline load would be one). */
  static final class CountingStore implements DefinitionStore {
    final DefinitionStore inner;
    final AtomicLong reads = new AtomicLong();
    final AtomicLong nonDefinitionReads = new AtomicLong();

    CountingStore(DefinitionStore inner) {
      this.inner = inner;
    }

    @Override public List<Listed> list() { return inner.list(); }

    @Override public Optional<Stored> read(String path) {
      reads.incrementAndGet();
      if (!path.endsWith(EXTENSION)) nonDefinitionReads.incrementAndGet();
      return inner.read(path);
    }

    @Override public String write(String path, byte[] content) { return inner.write(path, content); }

    @Override public void delete(String path) { inner.delete(path); }
  }

  @BeforeEach
  void setUp() {
    store = new CountingStore(new FileSystemDefinitionStore(repo));
    projects = new ProjectList(List.of("sales", "Finance"));
    catalog = new ServiceCatalog(store, projects);
    catalog.build();
    publisher = new Publisher(store, catalog, Clock.fixed(Instant.parse("2026-12-27T10:00:00Z"), ZoneOffset.UTC));
  }

  static List<PipelineField> ordersFields() {
    return List.of(
        new PipelineField("order_id", PipelineFieldType.INTEGER, 9, 0, true),
        new PipelineField("region", PipelineFieldType.STRING, 20, null, false),
        new PipelineField("amount", PipelineFieldType.BIGNUMBER, 12, 2, false),
        new PipelineField("order_date", PipelineFieldType.DATE, null, null, false),
        new PipelineField("quantity", PipelineFieldType.INTEGER, null, null, false));
  }

  Publisher.Request req(String project, String name, String pipeline) {
    return new Publisher.Request(project, name, "Orders by region", pipeline, "1.3", "Output",
        ordersFields(), Map.of("order_date", TypeMapping.Declared.DATE, "quantity", TypeMapping.Declared.INTEGER),
        List.of(new ServiceDefinition.Parameter("region_filter", SqlType.varchar(20), "REGION", null)),
        List.of(new ServiceDefinition.Lineage("region", "Read orders", "region", true, null),
            new ServiceDefinition.Lineage("amount", "Sum", "amount", false, "Group by")),
        null, "admin");
  }

  @Test
  void publishWritesDefinitionNextToPipeline() throws Exception {
    Publisher.Result r = publisher.publish(req("sales", "orders", "/public/sales/orders.hpl"));
    assertEquals("/public/sales/orders.hds", r.path());
    assertTrue(Files.isRegularFile(repo.resolve("public/sales/orders.hds")));
    String json = Files.readString(repo.resolve("public/sales/orders.hds"), StandardCharsets.UTF_8);
    assertTrue(json.contains("\"type\" : \"DECIMAL(12,2)\""), json);
    assertTrue(json.contains("\"version\" : \"1.3\""), json);
    assertTrue(json.contains("\"publishedAt\" : \"2026-12-27T10:00:00Z\""), json);
    assertEquals(List.of("amount: not pushed down: Group by"), r.warnings());

    ServiceDefinition d = catalog.get("SALES", "Orders").orElseThrow().definition();
    assertEquals(r.definition(), d);
    assertEquals(List.of("BIGINT", "VARCHAR(20)", "DECIMAL(12,2)", "DATE", "INTEGER"),
        d.columns().stream().map(c -> c.type().sql()).toList());
    assertFalse(d.columns().get(0).nullable());
    assertTrue(d.columns().get(1).nullable());
    assertEquals(ServiceDefinition.Cache.DEFAULT, d.cache());
    // a fresh catalog reads the same definition back from the file
    ServiceCatalog again = new ServiceCatalog(store, projects);
    again.build();
    assertEquals(d, again.get("sales", "orders").orElseThrow().definition());
  }

  @Test
  void aServiceMayCutAResultAtTheRowLimitOnlyWhenItsPublisherSaysSo() throws Exception {
    Publisher.Request base = req("sales", "orders", "/public/sales/orders.hpl");
    ServiceDefinition plain = publisher.publish(base).definition();
    assertFalse(plain.cutsAtRowLimit(), "the default fails the query");
    assertFalse(Files.readString(repo.resolve("public/sales/orders.hds")).contains("onRowLimit"),
        "the default isn't written, so older servers read the file as before");
    Publisher.Request cut = new Publisher.Request(base.project(), base.name(), base.description(), base.pipelinePath(),
        base.pipelineVersion(), base.step(), base.fields(), base.declared(), base.parameters(), base.lineage(),
        base.cache(), base.user(), base.sources(), base.columnParameters(), "cut");
    publisher.publish(cut);
    assertTrue(Files.readString(repo.resolve("public/sales/orders.hds")).contains("\"onRowLimit\" : \"cut\""));
    assertTrue(catalog.get("sales", "orders").orElseThrow().definition().cutsAtRowLimit());
    assertTrue(DefinitionJson.read(Files.readAllBytes(repo.resolve("public/sales/orders.hds"))).cutsAtRowLimit());
    Publisher.Request fail = new Publisher.Request(base.project(), base.name(), base.description(),
        base.pipelinePath(), base.pipelineVersion(), base.step(), base.fields(), base.declared(), base.parameters(),
        base.lineage(), base.cache(), base.user(), base.sources(), base.columnParameters(), "fail");
    assertFalse(publisher.publish(fail).definition().cutsAtRowLimit());
    Publisher.Request bad = new Publisher.Request(base.project(), base.name(), base.description(),
        base.pipelinePath(), base.pipelineVersion(), base.step(), base.fields(), base.declared(), base.parameters(),
        base.lineage(), base.cache(), base.user(), base.sources(), base.columnParameters(), "truncate");
    assertEquals("HDS-DEFINITION", assertThrows(PublishException.class, () -> publisher.publish(bad)).code());
  }

  /** Polling the repository (the server plugin): unchanged files aren't read again, and the version only moves on a change. */
  @Test
  void refreshReadsOnlyWhatChanged() throws Exception {
    publisher.publish(req("sales", "orders", "/public/sales/orders.hpl"));
    publisher.publish(req("finance", "orders", "/public/finance/orders.hpl"));
    ServiceCatalog polled = new ServiceCatalog(store, projects);
    polled.build();
    long version = polled.version();
    long reads = store.reads.get();
    assertFalse(polled.refresh());
    assertEquals(version, polled.version());
    assertEquals(reads, store.reads.get());

    // another server (or a person) changes one file and removes another
    Path changed = repo.resolve("public/sales/orders.hds");
    Files.writeString(changed, Files.readString(changed).replace("Orders by region", "Orders by region, changed"));
    Files.setLastModifiedTime(changed, java.nio.file.attribute.FileTime.fromMillis(System.currentTimeMillis() + 5_000));
    Files.delete(repo.resolve("public/finance/orders.hds"));
    assertTrue(polled.refresh());
    assertEquals(reads + 1, store.reads.get());
    assertTrue(polled.version() > version);
    assertEquals("Orders by region, changed", polled.get("sales", "orders").orElseThrow().definition().description());
    assertTrue(polled.get("finance", "orders").isEmpty());
  }

  @Test
  void defaultProjectIsMain() {
    Publisher.Request r = req(null, "orders", "/public/orders.hpl");
    publisher.publish(r);
    assertTrue(catalog.get("main", "orders").isPresent());
  }

  @Test
  void namesAreUniquePerProjectIgnoringCase() {
    publisher.publish(req("sales", "orders", "/public/a/orders.hpl"));
    var e = assertThrows(PublishException.class, () -> publisher.publish(req("Sales", "ORDERS", "/public/b/x.hpl")));
    assertEquals("HDS-DUPLICATE", e.code());
    // same name in another project is fine
    publisher.publish(req("finance", "orders", "/public/b/orders.hpl"));
    assertEquals(2, catalog.list(null, null, x -> true).size());
    // republishing the same service updates it
    publisher.publish(req("sales", "orders", "/public/a/orders.hpl"));
    assertEquals(2, catalog.list(null, null, x -> true).size());
  }

  @Test
  void refusesBadInput() {
    assertEquals("HDS-PROJECT", assertThrows(PublishException.class,
        () -> publisher.publish(req("nope", "orders", "/p/o.hpl"))).code());
    assertEquals("HDS-NAME", assertThrows(PublishException.class,
        () -> publisher.publish(req("sales", "bad name", "/p/o.hpl"))).code());
    assertEquals("HDS-PIPELINE", assertThrows(PublishException.class,
        () -> publisher.publish(req("sales", "o", "relative.hpl"))).code());
    var dup = new Publisher.Request("sales", "o", null, "/p/o.hpl", "1", "s",
        List.of(PipelineField.of("A", PipelineFieldType.STRING), PipelineField.of("a", PipelineFieldType.STRING)),
        null, null, null, null, "u");
    assertEquals("HDS-COLUMNS", assertThrows(PublishException.class, () -> publisher.publish(dup)).code());
    var badType = new Publisher.Request("sales", "o", null, "/p/o.hpl", "1", "s",
        List.of(PipelineField.of("a", PipelineFieldType.STRING)), Map.of("a", TypeMapping.Declared.DATE),
        null, null, null, "u");
    assertEquals("HDS-TYPE", assertThrows(PublishException.class, () -> publisher.publish(badType)).code());
    var noVersion = new Publisher.Request("sales", "o", null, "/p/o.hpl", " ", "s",
        List.of(PipelineField.of("a", PipelineFieldType.STRING)), null, null, null, null, "u");
    assertEquals("HDS-PIPELINE", assertThrows(PublishException.class, () -> publisher.publish(noVersion)).code());
    assertTrue(catalog.list(null, null, x -> true).isEmpty());
  }

  @Test
  void unpublishAndPipelineEvents() {
    publisher.publish(req("sales", "orders", "/public/sales/orders.hpl"));
    publisher.publish(req("sales", "orders2", "/public/sales/orders.hpl"));
    publisher.publish(req("sales", "other", "/public/sales/other.hpl"));
    long v = catalog.version();

    // the pipeline was saved without the service step: its services are unpublished
    assertEquals(List.of(), catalog.onPipelineSaved("/public/sales/orders.hpl", Set.of("Output", "Read")));
    List<String> gone = catalog.onPipelineSaved("/public/sales/orders.hpl", Set.of("Read"));
    assertEquals(Set.of("sales.orders", "sales.orders2"), Set.copyOf(gone));
    assertFalse(Files.exists(repo.resolve("public/sales/orders.hds")));
    assertTrue(catalog.version() > v);

    assertEquals(List.of("sales.other"), catalog.onPipelineDeleted("/public/sales/other.hpl"));
    assertTrue(catalog.list(null, null, x -> true).isEmpty());

    publisher.publish(req("sales", "orders", "/public/sales/orders.hpl"));
    publisher.unpublish("sales", "orders");
    assertTrue(catalog.get("sales", "orders").isEmpty());
    assertEquals("HDS-NOT-FOUND", assertThrows(PublishException.class,
        () -> publisher.unpublish("sales", "orders")).code());
  }

  @Test
  void repositoryEventsMoveDeleteAndAcl() throws Exception {
    publisher.publish(req("sales", "orders", "/public/sales/orders.hpl"));
    Files.createDirectories(repo.resolve("public/archive"));
    Files.move(repo.resolve("public/sales/orders.hds"), repo.resolve("public/archive/orders.hds"));
    catalog.onMoved("/public/sales/orders.hds", "/public/archive/orders.hds");
    assertEquals("/public/archive/orders.hds", catalog.get("sales", "orders").orElseThrow().path());

    long v = catalog.version();
    catalog.onAclChanged("/public/archive/orders.hds");
    assertEquals(v + 1, catalog.version());

    Files.delete(repo.resolve("public/archive/orders.hds"));
    catalog.onDeleted("/public/archive/orders.hds");
    assertTrue(catalog.get("sales", "orders").isEmpty());
    catalog.onSaved("/public/sales/orders.hpl"); // a pipeline save is not a definition: ignored
  }

  @Test
  void badFilesAndUnknownProjectsAreSkippedNotFatal() throws Exception {
    Files.createDirectories(repo.resolve("public"));
    Files.writeString(repo.resolve("public/broken.hds"), "{ not json");
    publisher.publish(req("finance", "ledger", "/public/ledger.hpl"));
    ProjectList fewer = new ProjectList(List.of("sales"));
    ServiceCatalog c = new ServiceCatalog(store, fewer);
    c.build();
    assertTrue(c.list(null, null, x -> true).isEmpty());
    assertEquals(2, c.problems().size(), c.problems().toString());
  }

  @Test
  void projectList() {
    assertEquals(List.of("main", "sales", "Finance"), projects.names());
    assertEquals("Finance", projects.find("FINANCE"));
    publisher.publish(req("finance", "ledger", "/public/ledger.hpl"));
    assertEquals("HDS-PROJECT", assertThrows(PublishException.class, () -> projects.remove("main", catalog)).code());
    assertEquals("HDS-PROJECT", assertThrows(PublishException.class, () -> projects.remove("finance", catalog)).code());
    projects.remove("sales", catalog);
    assertNull(projects.find("sales"));
    assertThrows(PublishException.class, () -> projects.add("two words"));
  }

  @Test
  void likePatternsAndVisibility() {
    publisher.publish(req("sales", "orders_eu", "/p/a.hpl"));
    publisher.publish(req("sales", "orders_us", "/p/b.hpl"));
    publisher.publish(req("sales", "ordersXus", "/p/c.hpl"));
    publisher.publish(req("finance", "ledger", "/p/d.hpl"));
    assertEquals(List.of("orders_eu", "orders_us", "ordersXus"),
        catalog.list("sales", "ORDERS%", x -> true).stream().map(e -> e.definition().name()).toList());
    assertEquals(List.of("orders_us"),
        catalog.list("sales", "orders\\_us", x -> true).stream().map(e -> e.definition().name()).toList());
    assertEquals(List.of("orders_us", "ordersXus"),
        catalog.list(null, "orders_us", x -> true).stream().map(e -> e.definition().name()).toList());
    assertEquals(List.of("ledger", "orders_eu"), catalog.list(null, null,
        e -> !e.definition().name().endsWith("us")).stream().map(e -> e.definition().name()).toList());
  }

  /** CWDI-490 test idea: publish 500 services, list them, and no pipeline is ever loaded. */
  @Test
  void fiveHundredServicesListFastWithoutLoadingPipelines(@TempDir Path snapDir) {
    for (int i = 0; i < 500; i++) {
      publisher.publish(req(i % 2 == 0 ? "sales" : "finance", "svc_" + i, "/public/p" + (i % 50) + "/pipe" + i + ".hpl"));
    }
    long readsAfterPublish = store.reads.get();

    // warm up, then time the metadata calls a BI tool makes on connect
    for (int i = 0; i < 20; i++) catalog.list(null, null, x -> true);
    long best = Long.MAX_VALUE;
    for (int i = 0; i < 20; i++) {
      long t0 = System.nanoTime();
      List<ServiceCatalog.Entry> all = catalog.list(null, null, x -> true);
      int cols = 0;
      for (ServiceCatalog.Entry e : all) cols += e.definition().columns().size();
      catalog.list("sales", "svc_1%", x -> true);
      catalog.get("finance", "svc_499");
      best = Math.min(best, System.nanoTime() - t0);
      assertEquals(500, all.size());
      assertEquals(2500, cols);
    }
    System.out.printf("CATALOG: list 500 services + columns + LIKE + get: best %.2f ms%n", best / 1e6);
    assertTrue(best < 100_000_000L, "listing 500 services took " + best / 1e6 + " ms");
    assertEquals(readsAfterPublish, store.reads.get(), "metadata calls must not read any file");
    assertEquals(0, store.nonDefinitionReads.get(), "no pipeline was read");

    // start-up: full build, then from a snapshot where nothing changed (no file is read)
    long t0 = System.nanoTime();
    ServiceCatalog cold = new ServiceCatalog(store, projects);
    cold.build();
    long full = System.nanoTime() - t0;
    assertEquals(500, cold.list(null, null, x -> true).size());
    Path snap = snapDir.resolve("catalog.json");
    cold.writeSnapshot(snap);
    ServiceCatalog warm = new ServiceCatalog(store, projects);
    t0 = System.nanoTime();
    warm.build(snap);
    long fromSnap = System.nanoTime() - t0;
    assertEquals(0, warm.fileReads());
    assertEquals(500, warm.list(null, null, x -> true).size());
    System.out.printf("CATALOG: start-up build 500 files %.1f ms, from snapshot %.1f ms%n", full / 1e6, fromSnap / 1e6);

    // a changed file is read again on reconcile, a removed one is dropped
    publisher.publish(req("sales", "svc_0", "/public/p0/pipe0.hpl"));
    store.delete("/public/p1/svc_1.hds");
    ServiceCatalog rec = new ServiceCatalog(store, projects);
    rec.build(snap);
    assertEquals(499, rec.list(null, null, x -> true).size());
    assertTrue(rec.fileReads() <= 1, "reads " + rec.fileReads());
  }

  @Test
  void concurrentReadsDuringChanges() throws Exception {
    for (int i = 0; i < 50; i++) publisher.publish(req("sales", "s" + i, "/p/x" + i + ".hpl"));
    List<Throwable> errors = new ArrayList<>();
    Thread reader = new Thread(() -> {
      try {
        for (int i = 0; i < 5000; i++) {
          int n = catalog.list("sales", null, x -> true).size();
          if (n < 50 || n > 100) throw new AssertionError("size " + n);
        }
      } catch (Throwable t) {
        synchronized (errors) { errors.add(t); }
      }
    });
    reader.start();
    for (int i = 50; i < 100; i++) publisher.publish(req("sales", "s" + i, "/p/x" + i + ".hpl"));
    reader.join();
    assertEquals(List.of(), errors);
  }
}
