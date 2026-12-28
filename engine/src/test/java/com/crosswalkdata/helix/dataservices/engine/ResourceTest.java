package com.crosswalkdata.helix.dataservices.engine;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Warm executor pool, admission, cancel, timeout, failures, memory limit and spill, lock-down. */
class ResourceTest {
  @TempDir Path dir;
  BufferAllocator allocator;
  Fixture fx;
  QueryEngine engine;
  Path work;

  @BeforeEach
  void setUp() throws Exception {
    allocator = new RootAllocator();
    fx = new Fixture(dir, 100_000);
    work = dir.resolve("work");
    engine = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(work).withSlots(2)
        .withTimeouts(Duration.ZERO, Duration.ofMillis(300)));
  }

  @AfterEach
  void tearDown() {
    engine.close();
    allocator.close();
  }

  PlannedQuery plan(String sql) {
    return engine.prepare(sql, QueryContext.ALL);
  }

  /** Runs on another thread, cancels after {@code waitMs}, returns the error and how long the source took to stop. */
  record Stopped(EngineException error, long sourceStopMs, long totalMs) {}

  Stopped cancelAfter(String sql, long waitMs) throws Exception {
    RunningQuery rq = engine.execute(plan(sql), List.of(), allocator, Duration.ZERO);
    AtomicReference<Throwable> failure = new AtomicReference<>();
    long t0 = System.nanoTime();
    Thread reader = new Thread(() -> {
      try {
        Fixture.read(rq.result());
      } catch (Throwable e) {
        failure.set(e);
      }
    });
    reader.start();
    Thread.sleep(waitMs);
    rq.cancel();
    reader.join(10_000);
    assertFalse(reader.isAlive(), "reader still blocked after cancel");
    ServiceScan.Stats st = rq.scans().values().iterator().next().stats();
    long stopMs = st.stoppedAtNanos == 0 ? -1 : (st.stoppedAtNanos - rq.cancelledAtNanos()) / 1_000_000;
    long total = (System.nanoTime() - t0) / 1_000_000;
    rq.close();
    assertNotNull(failure.get(), "a cancelled query must end with an error, not a short result");
    return new Stopped(rq.translate(failure.get()), stopMs, total);
  }

  @Test
  void cancelStopsTheSource() throws Exception {
    fx.data.put("orders", GeneratedData.orders(50_000_000).throttle(20));
    Stopped s = cancelAfter("SELECT region, COUNT(*) AS n FROM orders GROUP BY region", 700);
    System.out.printf("CANCEL: %s; source stopped %d ms after cancel%n", s.error().getMessage(), s.sourceStopMs());
    assertEquals("HDS-CANCELLED", s.error().code());
    assertTrue(s.sourceStopMs() >= 0 && s.sourceStopMs() < 1_000, "source stopped after " + s.sourceStopMs() + " ms");
  }

  /** Design change 3: a service read twice is read inside the statement, so cancel covers it (spike: 5.9 s). */
  @Test
  void cancelOfASelfJoinIsPrompt() throws Exception {
    fx.data.put("orders", GeneratedData.orders(50_000_000).throttle(20));
    Stopped s = cancelAfter("SELECT a.region, COUNT(*) AS n FROM orders a JOIN orders b ON a.order_id = b.order_id "
        + "GROUP BY a.region", 700);
    System.out.printf("CANCEL SELF-JOIN: %s; source stopped %d ms after cancel; %d ms in all%n",
        s.error().code(), s.sourceStopMs(), s.totalMs());
    assertEquals("HDS-CANCELLED", s.error().code());
    assertTrue(s.sourceStopMs() >= 0 && s.sourceStopMs() < 1_000, "source stopped after " + s.sourceStopMs() + " ms");
    assertTrue(s.totalMs() < 2_500, "took " + s.totalMs() + " ms");
  }

  /** Design change 4: cancel works before execution, and the scans never start producing. */
  @Test
  void cancelBeforeExecution() throws Exception {
    fx.data.put("orders", GeneratedData.orders(50_000_000).throttle(20));
    RunningQuery rq = engine.execute(plan("SELECT COUNT(*) AS n FROM orders"), List.of(), allocator, Duration.ZERO);
    rq.cancel();
    EngineException e = assertThrows(EngineException.class, rq::result);
    assertEquals("HDS-CANCELLED", e.code());
    assertEquals(0, rq.scans().values().iterator().next().stats().rowsRead.get());
    rq.close();
  }

  /** CWDI-501: administrators see running queries without values, and cancel one by its id. */
  @Test
  void runningQueriesAreListedAndCancelledById() throws Exception {
    fx.data.put("orders", GeneratedData.orders(50_000_000).throttle(20));
    RunningQuery rq = engine.execute(plan("SELECT region, COUNT(*) AS n FROM orders WHERE region <> 'Secret' "
        + "GROUP BY region"), List.of(), allocator, Duration.ZERO, 0, "ann");
    AtomicReference<Throwable> failure = new AtomicReference<>();
    Thread reader = new Thread(() -> {
      try {
        Fixture.read(rq.result());
      } catch (Throwable e) {
        failure.set(e);
      }
    });
    reader.start();
    Thread.sleep(300);
    List<RunningQuery.Live> live = engine.live();
    assertEquals(1, live.size());
    RunningQuery.Live q = live.get(0);
    assertEquals(rq.id, q.id());
    assertEquals("ann", q.user());
    assertEquals(List.of("main.orders"), q.services());
    assertEquals("scanning", q.phase());
    assertFalse(q.sql().contains("Secret"), q.sql());
    assertTrue(q.sql().contains("'?'"), q.sql());

    assertTrue(engine.cancel(424242).isEmpty(), "no such query");
    assertEquals(rq.id, engine.cancel(rq.id).orElseThrow().id());
    reader.join(10_000);
    assertEquals("HDS-CANCELLED", rq.translate(failure.get()).code());
    rq.close();
    assertTrue(engine.live().isEmpty(), "a closed query leaves the list");
  }

  @Test
  void timeout() throws Exception {
    fx.data.put("orders", GeneratedData.orders(50_000_000).throttle(20));
    long t0 = System.nanoTime();
    RunningQuery rq = engine.execute(plan("SELECT COUNT(*) AS n FROM orders"), List.of(), allocator,
        Duration.ofMillis(300));
    Throwable t = assertThrows(Throwable.class, () -> Fixture.read(rq.result()));
    long ms = (System.nanoTime() - t0) / 1_000_000;
    EngineException e = rq.translate(t);
    rq.close();
    System.out.printf("TIMEOUT: %s after %d ms (timeout 300 ms)%n", e.code(), ms);
    assertEquals("HDS-TIMEOUT", e.code());
    assertTrue(ms < 1_500, "took " + ms);
  }

  @Test
  void sourceFailureMidStreamIsAnError() throws Exception {
    fx.failAfter.put("orders", 1);
    RunningQuery rq = engine.execute(plan("SELECT order_id FROM orders"), List.of(), allocator, null);
    Throwable t = assertThrows(Throwable.class, () -> Fixture.read(rq.result()));
    EngineException e = rq.translate(t);
    rq.close();
    System.out.printf("SOURCE FAILURE: %s%n", e.getMessage());
    assertEquals("HDS-SCAN-FAILED", e.code());
    assertTrue(e.getMessage().contains("worker lost"), e.getMessage());
    // the slot is usable again afterwards
    try (RunningQuery ok = engine.execute(plan("SELECT COUNT(*) AS n FROM customers"), List.of(), allocator, null)) {
      assertEquals(List.of(List.of("100000")), Fixture.read(ok.result()));
    }
  }

  @Test
  void aSourceSendingOtherTypesIsRefused() throws Exception {
    fx.data.put("customers", GeneratedData.orders(10)); // wrong shape for the published customers service
    RunningQuery rq = engine.execute(plan("SELECT name FROM customers"), List.of(), allocator, null);
    EngineException e = assertThrows(EngineException.class, rq::result);
    rq.close();
    assertEquals("HDS-SCAN-SCHEMA", e.code(), e.getMessage());
  }

  /** Design change 1: queries reuse a warm instance; per-query objects don't leak into the next query. */
  @Test
  void warmPoolReusesInstances() throws Exception {
    long started = engine.executorInstancesStarted();
    long[] ms = new long[30];
    for (int i = 0; i < ms.length; i++) {
      long t0 = System.nanoTime();
      try (RunningQuery rq = engine.execute(plan("SELECT COUNT(*) AS n FROM customers WHERE segment = ?"),
          List.of(i % 2 == 0 ? "SMB" : "Retail"), allocator, null)) {
        assertEquals(1, Fixture.read(rq.result()).size());
      }
      ms[i] = (System.nanoTime() - t0) / 1_000;
    }
    assertEquals(started, engine.executorInstancesStarted(), "no new executor instance per query");
    java.util.Arrays.sort(ms);
    System.out.printf("WARM POOL: 30 small queries, p50 %.1f ms, p95 %.1f ms, instances started %d%n",
        ms[15] / 1e3, ms[28] / 1e3, engine.executorInstancesStarted());
    assertEquals(2, engine.freeSlots());
  }

  @Test
  void instancesAreReplacedAfterTheirQuota() throws Exception {
    try (QueryEngine e = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(dir.resolve("w2"))
        .withSlots(1).withQueriesPerInstance(3))) {
      long before = e.executorInstancesStarted();
      for (int i = 0; i < 7; i++) {
        try (RunningQuery rq = e.execute(e.prepare("SELECT 1 AS x", QueryContext.ALL), List.of(), allocator, null)) {
          Fixture.read(rq.result());
        }
      }
      assertEquals(before + 2, e.executorInstancesStarted());
    }
  }

  @Test
  void admissionRefusesWhenAllSlotsAreBusy() throws Exception {
    RunningQuery a = engine.execute(plan("SELECT 1 AS x"), List.of(), allocator, null);
    RunningQuery b = engine.execute(plan("SELECT 2 AS x"), List.of(), allocator, null);
    EngineException e = assertThrows(EngineException.class,
        () -> engine.execute(plan("SELECT 3 AS x"), List.of(), allocator, null));
    assertEquals("HDS-BUSY", e.code());
    a.close();
    try (RunningQuery c = engine.execute(plan("SELECT 3 AS x"), List.of(), allocator, null)) {
      assertEquals(List.of(List.of("3")), Fixture.read(c.result()));
    }
    b.close();
  }

  /** CWDI-499: the per-user and per-service limits hold at the engine, and a refused query frees nothing it lacks. */
  @Test
  void admissionHoldsPerUserAndPerServiceLimits() throws Exception {
    try (QueryEngine e = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(dir.resolve("w-adm"))
        .withSlots(3).withAdmission(1, 2).withTimeouts(Duration.ZERO, Duration.ofMillis(200)))) {
      PlannedQuery orders = e.prepare("SELECT COUNT(*) AS n FROM orders", QueryContext.ALL);
      PlannedQuery one = e.prepare("SELECT 1 AS x", QueryContext.ALL);
      RunningQuery ann = e.execute(orders, List.of(), allocator, null, 0, "ann");
      EngineException perUser = assertThrows(EngineException.class,
          () -> e.execute(one, List.of(), allocator, null, 0, "ann"));
      assertEquals("HDS-BUSY", perUser.code());
      assertTrue(perUser.getMessage().contains("per-user limit"), perUser.getMessage());
      RunningQuery bob = e.execute(orders, List.of(), allocator, null, 0, "bob");
      EngineException perService = assertThrows(EngineException.class,
          () -> e.execute(orders, List.of(), allocator, null, 0, "cid"));
      assertTrue(perService.getMessage().contains("main.orders"), perService.getMessage());
      try (RunningQuery cid = e.execute(one, List.of(), allocator, null, 0, "cid")) {
        assertEquals(List.of(List.of("1")), Fixture.read(cid.result()));
      }
      assertEquals(2, e.runningQueries());
      ann.close();
      bob.close();
      assertEquals(0, e.runningQueries());
      assertEquals(3, e.freeSlots());
    }
  }

  /** GROUP BY on 3M distinct keys with a 64 MB limit: completes by spilling; Java heap barely moves. */
  @Test
  void memoryLimitSpills() throws Exception {
    fx.data.put("orders", GeneratedData.orders(3_000_000));
    try (QueryEngine e = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(dir.resolve("w3"))
        .withSlots(1).withMemory("64MB", "4GB").withThreads(4))) {
      String sql = "SELECT order_id, customer_id, product, SUM(amount) AS total FROM orders "
          + "GROUP BY order_id, customer_id, product ORDER BY total DESC, order_id LIMIT 5";
      System.gc();
      long heap0 = heapUsed();
      long t0 = System.nanoTime();
      try (RunningQuery rq = e.execute(e.prepare(sql, QueryContext.ALL), List.of(), allocator, null)) {
        List<List<String>> rows = Fixture.read(rq.result());
        long ms = (System.nanoTime() - t0) / 1_000_000;
        System.out.printf("SPILL: %d rows in %d ms; max spill %.1f MB; heap delta %.1f MB%n", rows.size(), ms,
            rq.maxSpillBytes() / 1e6, (heapUsed() - heap0) / 1e6);
        assertEquals(5, rows.size());
        assertTrue(rq.maxSpillBytes() > 0, "expected spill to disk");
      }
      assertEquals(0, ExecutorPool.treeSize(dir.resolve("w3")), "spill data left after the query");
    }
  }

  @Test
  void memoryAndDiskCapsGiveAClearError() throws Exception {
    fx.data.put("orders", GeneratedData.orders(3_000_000));
    try (QueryEngine e = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(dir.resolve("w4"))
        .withSlots(1).withMemory("32MB", "1MB").withThreads(2))) {
      RunningQuery rq = e.execute(e.prepare("SELECT order_id, product, SUM(amount) AS t FROM orders "
          + "GROUP BY order_id, product ORDER BY t DESC LIMIT 5", QueryContext.ALL), List.of(), allocator, null);
      Throwable t = assertThrows(Throwable.class, () -> Fixture.read(rq.result()));
      EngineException ee = rq.translate(t);
      rq.close();
      System.out.printf("CAPS: %s%n", ee.getMessage());
      assertEquals("HDS-RESOURCES", ee.code());
    }
  }

  /** Defence in depth: even SQL that reached the executor could not read server files or unlock settings. */
  @Test
  void executorIsLockedDown() throws Exception {
    try (ExecutorPool pool = new ExecutorPool(EngineSettings.defaults(dir.resolve("w5")).withSlots(1));
         ExecutorPool.Lease lease = pool.acquire();
         var st = lease.connection.createStatement()) {
      Exception e1 = assertThrows(Exception.class, () -> st.executeQuery("SELECT * FROM read_csv('/etc/hosts')"));
      Exception e2 = assertThrows(Exception.class, () -> st.execute("SET enable_external_access = true"));
      Exception e3 = assertThrows(Exception.class, () -> st.execute("INSTALL httpfs"));
      System.out.printf("LOCKDOWN: %s | %s | %s%n", first(e1), first(e2), first(e3));
    }
  }

  @Test
  void settingsRefuseOddSizes() {
    assertThrows(IllegalArgumentException.class,
        () -> EngineSettings.defaults(dir).withMemory("1GB'; SET x=1; --", "1GB"));
  }

  static String first(Exception e) {
    return e.getMessage().lines().filter(l -> !l.isBlank()).findFirst().orElse("");
  }

  static long heapUsed() {
    Runtime r = Runtime.getRuntime();
    return r.totalMemory() - r.freeMemory();
  }
}
