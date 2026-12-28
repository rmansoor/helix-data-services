package com.crosswalkdata.helix.dataservices.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** CWDI-497: the result cache in front of the sources, through the engine. */
class ResultCacheTest {

  @TempDir Path dir;
  Fixture fx;
  BufferAllocator allocator;
  final AtomicInteger opens = new AtomicInteger();
  final MutableClock clock = new MutableClock();
  ResultCache cache;
  QueryEngine engine;

  @BeforeEach
  void setUp() throws Exception {
    allocator = new RootAllocator();
    fx = new Fixture(dir, 50_000);
    start(ResultCache.Settings.defaults(dir.resolve("cache")));
  }

  void start(ResultCache.Settings s) throws Exception {
    if (engine != null) engine.close();
    if (cache != null) cache.close();
    ServiceSources counted = (entry, request, a) -> {
      opens.incrementAndGet();
      return fx.sources.open(entry, request, a);
    };
    cache = new ResultCache(counted, s, allocator, clock);
    engine = new QueryEngine(fx.catalog, cache, EngineSettings.defaults(dir.resolve("work")).withSlots(16)
        .withAdmission(0, 0));
  }

  @AfterEach
  void tearDown() {
    engine.close();
    cache.close();
    allocator.close();
  }

  record Run(List<List<String>> rows, List<QueryHistory.Scan> scans) {}

  Run run(String sql, Object... params) throws Exception {
    return runAs("ann", sql, params);
  }

  Run runAs(String user, String sql, Object... params) throws Exception {
    PlannedQuery p = engine.prepare(sql, QueryContext.ALL);
    try (RunningQuery rq = engine.execute(p, List.of(params), allocator, Duration.ZERO, 0, user)) {
      List<List<String>> rows = Fixture.read(rq.result());
      return new Run(rows, rq.historyScans());
    }
  }

  static String how(Run r) {
    return r.scans().get(0).cache();
  }

  long files() throws IOException {
    try (Stream<Path> s = Files.list(dir.resolve("cache"))) {
      return s.count();
    }
  }

  static final String BY_REGION = "SELECT region, COUNT(*) AS n, SUM(quantity) AS q FROM orders GROUP BY region "
      + "ORDER BY region";

  @Test
  void tenIdenticalQueriesAtOnceRunOneScanAndGetTheSameRows() throws Exception {
    fx.data.get("orders").throttle(5); // a fill that takes a while, so the queries meet it
    ExecutorService pool = Executors.newFixedThreadPool(10);
    try {
      List<Callable<Run>> calls = new ArrayList<>();
      for (int i = 0; i < 10; i++) calls.add(() -> run(BY_REGION));
      List<Run> runs = new ArrayList<>();
      for (Future<Run> f : pool.invokeAll(calls, 2, TimeUnit.MINUTES)) runs.add(f.get());
      assertEquals(1, opens.get(), "one scan for ten queries");
      for (Run r : runs) assertEquals(runs.get(0).rows(), r.rows());
      assertFalse(runs.get(0).rows().isEmpty());
      assertEquals(1, runs.stream().filter(r -> how(r).equals(ResultCache.MISS)).count());
      assertEquals(9, runs.stream().filter(r -> !how(r).equals(ResultCache.MISS)).count());
      ResultCache.Stats s = cache.stats();
      assertEquals(1, s.misses());
      assertEquals(9, s.hits() + s.shared());
    } finally {
      pool.shutdownNow();
    }
    fx.data.get("orders").throttle(0);
    // and the same rows as without a cache
    try (QueryEngine plain = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(dir.resolve("plain")))) {
      try (RunningQuery rq = plain.execute(plain.prepare(BY_REGION, QueryContext.ALL), List.of(), allocator,
          Duration.ZERO, 0, "ann")) {
        assertEquals(Fixture.read(rq.result()), run(BY_REGION).rows());
      }
    }
  }

  @Test
  void aWiderCompleteEntryAnswersANarrowerQuery() throws Exception {
    Run all = run("SELECT region, status, quantity FROM orders");
    assertEquals(ResultCache.MISS, how(all));
    Run narrower = run("SELECT region, quantity FROM orders WHERE status = 'shipped' ORDER BY region, quantity");
    assertEquals(ResultCache.HIT, how(narrower), "fewer columns and one more filter: the wider entry answers");
    assertEquals(1, opens.get());
    cache.clear(null);
    Run fresh = run("SELECT region, quantity FROM orders WHERE status = 'shipped' ORDER BY region, quantity");
    assertEquals(ResultCache.MISS, how(fresh));
    assertEquals(fresh.rows(), narrower.rows(), "the wider entry gave the same rows as a scan of its own");
  }

  @Test
  void twoUsersNeverShareAnEntryEvenWhenTheirScansAreTheSame() throws Exception {
    // The scan runs as the caller: bob may reach fewer rows (another connection, a rule, a variable).
    GeneratedData bobs = GeneratedData.orders(1_000);
    List<String> openedFor = new java.util.concurrent.CopyOnWriteArrayList<>();
    ServiceSources perUser = new ServiceSources() {
      @Override
      public ServiceScan open(ServiceCatalog.Entry e, com.crosswalkdata.helix.dataservices.pushdown.ScanRequest r,
                              BufferAllocator a) throws IOException {
        return open(e, r, a, null);
      }

      @Override
      public ServiceScan open(ServiceCatalog.Entry e, com.crosswalkdata.helix.dataservices.pushdown.ScanRequest r,
                              BufferAllocator a, String user) throws IOException {
        openedFor.add(user);
        return "bob".equals(user) ? bobs.open(r, a, 0) : fx.sources.open(e, r, a);
      }
    };
    engine.close();
    cache.close();
    cache = new ResultCache(perUser, ResultCache.Settings.defaults(dir.resolve("cache")), allocator, clock);
    engine = new QueryEngine(fx.catalog, cache, EngineSettings.defaults(dir.resolve("work")).withSlots(16)
        .withAdmission(0, 0));

    Run ann = runAs("ann", BY_REGION);
    Run bob = runAs("bob", BY_REGION);
    assertEquals(ResultCache.MISS, how(bob), "ann's entry is not bob's");
    assertFalse(ann.rows().equals(bob.rows()), "each got the rows of their own scan");
    // a wider entry of ann's doesn't answer bob either
    runAs("ann", "SELECT region, status, quantity FROM orders");
    assertEquals(ResultCache.MISS, how(runAs("bob", "SELECT region, quantity FROM orders WHERE status = 'shipped'")));
    // each still hits their own
    assertEquals(ResultCache.HIT, how(runAs("ann", BY_REGION)));
    Run bobAgain = runAs("bob", BY_REGION);
    assertEquals(ResultCache.HIT, how(bobAgain));
    assertEquals(bob.rows(), bobAgain.rows());
    assertEquals(List.of("ann", "bob", "ann", "bob"), openedFor, "every scan ran as its caller");
  }

  @Test
  void aNarrowerEntryDoesNotAnswerAWiderQuery() throws Exception {
    run("SELECT region FROM orders WHERE status = 'shipped'");
    Run wider = run("SELECT region FROM orders");
    assertEquals(ResultCache.MISS, how(wider));
    assertEquals(2, opens.get());
  }

  @Test
  void aLimitedEntryAnswersOnlyTheSameFiltersWithNoBiggerLimit() {
    ServiceCatalog.Entry orders = fx.catalog.get("main", "orders").orElseThrow();
    var base = new com.crosswalkdata.helix.dataservices.pushdown.ScanRequest("main", "orders", List.of("region"),
        List.of(), 100L);
    ResultCache.Key limited = ResultCache.Key.of(orders, base);
    assertTrue(limited.answers(ResultCache.Key.of(orders, base.withLimit(10L))));
    assertFalse(ResultCache.Key.of(orders, base, "ann").answers(ResultCache.Key.of(orders, base.withLimit(10L), "bob")));
    assertTrue(ResultCache.Key.of(orders, base, "ann").answers(ResultCache.Key.of(orders, base.withLimit(10L), "ann")));
    assertFalse(limited.answers(ResultCache.Key.of(orders, base.withLimit(1000L))));
    assertFalse(limited.answers(ResultCache.Key.of(orders, new com.crosswalkdata.helix.dataservices.pushdown
        .ScanRequest("main", "orders", List.of("region"), List.of(), null))));
    var filtered = new com.crosswalkdata.helix.dataservices.pushdown.ScanRequest("main", "orders", List.of("region"),
        List.of(new com.crosswalkdata.helix.dataservices.pushdown.ScanRequest.PushedFilter("region",
            com.crosswalkdata.helix.dataservices.pushdown.ScanRequest.Op.EQ, List.of("north"))), 10L);
    assertFalse(limited.answers(ResultCache.Key.of(orders, filtered)), "the first 100 rows of all are not the first "
        + "10 of north");
  }

  @Test
  void valuesOfDifferentTypesAreDifferentKeys() {
    ServiceCatalog.Entry orders = fx.catalog.get("main", "orders").orElseThrow();
    var op = com.crosswalkdata.helix.dataservices.pushdown.ScanRequest.Op.EQ;
    var text = new com.crosswalkdata.helix.dataservices.pushdown.ScanRequest("main", "orders", List.of("region"),
        List.of(new com.crosswalkdata.helix.dataservices.pushdown.ScanRequest.PushedFilter("region", op,
            List.of("1"))), null);
    var number = new com.crosswalkdata.helix.dataservices.pushdown.ScanRequest("main", "orders", List.of("region"),
        List.of(new com.crosswalkdata.helix.dataservices.pushdown.ScanRequest.PushedFilter("region", op,
            List.of(1L))), null);
    assertFalse(ResultCache.Key.of(orders, text).id().equals(ResultCache.Key.of(orders, number).id()));
  }

  @Test
  void anEntryExpiresAfterItsTtl() throws Exception {
    assertEquals(ResultCache.MISS, how(run(BY_REGION)));
    clock.advance(Duration.ofMinutes(9));
    assertEquals(ResultCache.HIT, how(run(BY_REGION)));
    clock.advance(Duration.ofMinutes(2));
    assertEquals(ResultCache.MISS, how(run(BY_REGION)), "the default TTL is 10 minutes");
    assertEquals(2, opens.get());
    assertEquals(1, files(), "the expired file is gone");
  }

  @Test
  void theAdministratorsMaximumTtlWins() throws Exception {
    start(new ResultCache.Settings(dir.resolve("cache"), 1L << 30, 1L << 28, Duration.ofMinutes(10),
        Duration.ofMinutes(1)));
    run(BY_REGION);
    clock.advance(Duration.ofSeconds(61));
    assertEquals(ResultCache.MISS, how(run(BY_REGION)));
  }

  @Test
  void theBudgetEvictsTheLeastRecentlyUsedEntries() throws Exception {
    run("SELECT region FROM orders");
    long one = cache.stats().bytes();
    assertTrue(one > 0);
    start(new ResultCache.Settings(dir.resolve("cache"), one * 2 + one / 2, one * 2, Duration.ofMinutes(10),
        Duration.ofDays(1)));
    run("SELECT region FROM orders");                       // a
    clock.advance(Duration.ofSeconds(1));
    run("SELECT status FROM orders");                       // b
    clock.advance(Duration.ofSeconds(1));
    assertEquals(ResultCache.HIT, how(run("SELECT region FROM orders"))); // a used again: b is now the oldest
    clock.advance(Duration.ofSeconds(1));
    run("SELECT product FROM orders");                      // c: over budget, b goes
    assertTrue(cache.stats().bytes() <= one * 2 + one / 2, "within the budget");
    assertEquals(1, cache.stats().evictions());
    assertEquals(ResultCache.HIT, how(run("SELECT region FROM orders")));
    assertEquals(ResultCache.MISS, how(run("SELECT status FROM orders")));
  }

  @Test
  void aScanBiggerThanTheLargestEntryIsServedWholeButNotKept() throws Exception {
    start(new ResultCache.Settings(dir.resolve("cache"), 1L << 30, 4096, Duration.ofMinutes(10), Duration.ofDays(1)));
    Run first = run(BY_REGION);
    Run second = run(BY_REGION);
    assertEquals(first.rows(), second.rows(), "never truncated");
    assertEquals(ResultCache.MISS, how(second), "never offered again");
    assertEquals(2, opens.get());
    assertEquals(2, cache.stats().oversize());
    assertEquals(0, files());
    assertEquals(0, cache.stats().bytes());
  }

  @Test
  void aFailedScanFailsItsQueryAndLeavesNothing() throws Exception {
    fx.failAfter.put("orders", 1); // after its first batch
    assertThrows(Exception.class, () -> run(BY_REGION));
    assertEquals(0, files());
    assertEquals(0, cache.stats().entries());
    fx.failAfter.remove("orders");
    assertEquals(ResultCache.MISS, how(run(BY_REGION)), "a failure is never served from the cache");
  }

  @Test
  void cancellingTheOnlyReaderCancelsTheFillAndLeavesNothing() throws Exception {
    fx.data.put("orders", GeneratedData.orders(2_000_000).throttle(200)); // about 30 batches, 6 seconds
    PlannedQuery p = engine.prepare(BY_REGION, QueryContext.ALL);
    RunningQuery rq = engine.execute(p, List.of(), allocator, Duration.ZERO, 0, "ann");
    Thread reader = new Thread(() -> {
      try {
        Fixture.read(rq.result());
      } catch (Exception expected) {
        // cancelled
      }
    });
    reader.start();
    Thread.sleep(300);
    rq.cancel();
    reader.join(10_000);
    rq.close();
    long until = System.currentTimeMillis() + 5_000;
    while ((files() > 0 || cache.stats().entries() > 0) && System.currentTimeMillis() < until) Thread.sleep(50);
    assertEquals(0, files());
    assertEquals(0, cache.stats().entries());
    assertTrue(opensCancelled(), "the source was told to stop");
    fx.data.put("orders", GeneratedData.orders(50_000));
    assertEquals(ResultCache.MISS, how(run(BY_REGION)));
  }

  boolean opensCancelled() {
    return fx.data.get("orders").lastScanCancelled();
  }

  @Test
  void invalidatingAServiceDropsItsEntriesOnly() throws Exception {
    run(BY_REGION);
    run("SELECT segment FROM customers");
    ResultCache.Cleared c = cache.clear("main.orders");
    assertEquals(1, c.entries());
    assertTrue(c.bytes() > 0);
    assertEquals(ResultCache.MISS, how(run(BY_REGION)));
    assertEquals(ResultCache.HIT, how(run("SELECT segment FROM customers")));
  }

  @Test
  void aServiceWithItsCacheOffAndDraftsBypassIt() throws Exception {
    fx.publisher.publish(new com.crosswalkdata.helix.dataservices.catalog.Publisher.Request("main", "nocache", null,
        "/public/main/orders.hpl", "1", "Output", List.of(new com.crosswalkdata.helix.dataservices.catalog
            .PipelineField("region", com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType
            .STRING, 20, null, false)), java.util.Map.of(), List.of(), List.of(),
        new com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition.Cache(false, 0), "test"));
    fx.data.put("nocache", fx.data.get("orders"));
    assertEquals(ResultCache.OFF, how(run("SELECT region FROM nocache")));
    assertEquals(ResultCache.OFF, how(run("SELECT region FROM nocache")));
    assertEquals(0, files());
  }

  @Test
  void theFolderIsEmptiedAtStart() throws Exception {
    run(BY_REGION);
    assertTrue(files() > 0);
    start(ResultCache.Settings.defaults(dir.resolve("cache")));
    assertEquals(0, files());
  }

  @Test
  void theEntryListShowsNoValues() throws Exception {
    run("SELECT region FROM orders WHERE status = 'secret-value'");
    List<ResultCache.EntryInfo> list = cache.entries(null);
    assertEquals(1, list.size());
    assertNotNull(list.get(0).version());
    assertFalse(list.toString().contains("secret-value"));
  }

  /** A clock the tests move. */
  static final class MutableClock extends Clock {
    private Instant now = Instant.parse("2026-12-28T10:00:00Z");

    void advance(Duration d) {
      now = now.plus(d);
    }

    @Override
    public ZoneOffset getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(java.time.ZoneId zone) {
      return this;
    }

    @Override
    public synchronized Instant instant() {
      return now;
    }
  }
}
