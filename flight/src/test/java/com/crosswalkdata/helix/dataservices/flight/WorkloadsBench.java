package com.crosswalkdata.helix.dataservices.flight;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.catalog.PipelineField;
import com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType;
import com.crosswalkdata.helix.dataservices.catalog.Publisher;
import com.crosswalkdata.helix.dataservices.engine.EngineSettings;
import com.crosswalkdata.helix.dataservices.engine.Fixture;
import com.crosswalkdata.helix.dataservices.engine.GeneratedData;
import com.crosswalkdata.helix.dataservices.engine.PlannedQuery;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import com.crosswalkdata.helix.dataservices.engine.ResultCache;
import com.crosswalkdata.helix.dataservices.engine.RunningQuery;
import com.crosswalkdata.helix.dataservices.engine.ServiceSources;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The design's workloads W1-W9 (design 14, CWDI-514), on generated data, against the engine and the Flight SQL
 * endpoint in this JVM. Each workload measures its numbers and checks them against the design's target. The results
 * go to {@code hds.bench.out} as JSON (one run), and the test fails when a target is missed, after writing them.
 *
 * <p>Runs only with {@code -Dhds.bench=true} (the nightly workflow). {@code hds.bench.rows} sets the big data set
 * (default 10 M rows); the small one is 1 M rows. {@code hds.bench.only=W4,W9} runs only those workloads.
 *
 * <p>Where the design measures something this setup can't (a worker's dispatch, a database's session view), the
 * workload measures the nearest thing here and says so in its {@code note}.
 */
@EnabledIfSystemProperty(named = "hds.bench", matches = "true")
class WorkloadsBench {

  private final List<Map<String, Object>> results = new ArrayList<>();
  private final long bigRows = Long.getLong("hds.bench.rows", 10_000_000L);
  private final long smallRows = Long.getLong("hds.bench.smallRows", 1_000_000L);
  /** {@code hds.bench.only}: a comma-separated list of workloads to run (a local run of one); all when unset. */
  private final List<String> only = Arrays.stream(System.getProperty("hds.bench.only", "").split(","))
      .map(String::trim).filter(x -> !x.isEmpty()).toList();

  private boolean selected(String id) {
    return only.isEmpty() || only.contains(id);
  }

  @Test
  void workloads() throws Exception {
    Path out = Path.of(System.getProperty("hds.bench.out", "target/bench/result.json"));
    try (FlightTestSupport small = new FlightTestSupport("bench-small", smallRows, false,
        SignInGuard.defaults(), SessionTokens.defaults())) {
      run("W1", "warm query start", () -> w1(small));
      run("W6", "100 concurrent small queries from 10 users", () -> w6(small));
      run("W7", "catalog listing of 500 services", () -> w7(small));
      run("W9", "1,000 executions of one prepared statement", () -> w9(small));
      run("W8", "cancel during a long source read", () -> w8(small));
      run("W4", "dashboard repeat query (cache hit) on " + millions(smallRows) + " rows", () -> w4(small));
    }
    if (selected("W2") || selected("W3") || selected("W5")) {
      try (FlightTestSupport big = new FlightTestSupport("bench-big", bigRows, false,
          SignInGuard.defaults(), SessionTokens.defaults())) {
        run("W2", "selective filter on " + millions(bigRows) + " rows", () -> w2(big));
        run("W5", "transfer of " + millions(bigRows) + " rows x 10 columns", () -> w5(big));
        run("W3", "GROUP BY over " + millions(bigRows) + " rows with a small memory limit", () -> w3(big));
      }
    }

    Map<String, Object> run = new LinkedHashMap<>();
    run.put("at", Instant.now().toString());
    run.put("commit", System.getProperty("hds.bench.commit", ""));
    run.put("bigRows", bigRows);
    run.put("smallRows", smallRows);
    run.put("cpus", Runtime.getRuntime().availableProcessors());
    run.put("maxHeapMb", Runtime.getRuntime().maxMemory() / (1 << 20));
    run.put("workloads", results);
    Files.createDirectories(out.toAbsolutePath().getParent());
    Files.writeString(out, new com.fasterxml.jackson.databind.ObjectMapper().writerWithDefaultPrettyPrinter()
        .writeValueAsString(run));
    List<String> missed = results.stream().filter(r -> !Boolean.TRUE.equals(r.get("pass")))
        .map(r -> r.get("id") + " " + r.get("failed")).toList();
    System.out.println("BENCH written to " + out.toAbsolutePath());
    assertTrue(missed.isEmpty(), "targets missed: " + missed);
  }

  // ------------------------------------------------------------------ workloads

  /**
   * W1: plan (cached) + admission p95 < 50 ms; first batch p95 < 500 ms. 1,000 runs. The headline of each workload in
   * the trend is its first target's metric.
   */
  private Workload w1(FlightTestSupport t) throws Exception {
    QueryEngine e = t.engine;
    long[] start = new long[1000];
    long[] first = new long[1000];
    try (BufferAllocator a = new RootAllocator()) {
      for (int i = 0; i < 1000; i++) {
        long t0 = System.nanoTime();
        PlannedQuery again = e.prepare("SELECT order_id, amount FROM orders WHERE region = ? LIMIT 100",
            QueryContext.ALL);
        try (RunningQuery q = e.execute(again, List.of(i % 2 == 0 ? "North" : "West"), a, null)) {
          start[i] = System.nanoTime() - t0;
          ArrowReader r = q.result();
          r.loadNextBatch();
          first[i] = System.nanoTime() - t0;
          while (r.loadNextBatch()) {
            // drain
          }
        }
      }
    }
    return new Workload()
        .metric("startP50Ms", pct(start, 50)).metric("startP95Ms", pct(start, 95))
        .metric("firstBatchP50Ms", pct(first, 50)).metric("firstBatchP95Ms", pct(first, 95))
        .metric("plansBuilt", e.planner().plansBuilt())
        .target("startP95Ms", "<", 50).target("firstBatchP95Ms", "<", 500)
        .note("generated source in the server's JVM, not a worker: first batch is the engine's part only");
  }

  /** W2: rows the scan sends within 1.1 x the matching rows, with push-down; and without it, for contrast. */
  private Workload w2(FlightTestSupport t) throws Exception {
    String sql = "SELECT COUNT(*) AS n FROM orders WHERE order_id BETWEEN 1000000 AND 1009999";
    long[] on = scanRows(t.engine, sql);
    t.engine.planner().pushDown(false);
    long[] off;
    try {
      off = scanRows(t.engine, sql);
    } finally {
      t.engine.planner().pushDown(true);
    }
    double ratio = on[0] == 0 ? Double.MAX_VALUE : (double) on[1] / on[0];
    return new Workload().metric("matching", on[0]).metric("sentWithPushDown", on[1])
        .metric("sentWithoutPushDown", off[1]).metric("ratio", ratio).metric("millisWithPushDown", on[2])
        .metric("millisWithoutPushDown", off[2]).target("ratio", "<=", 1.1)
        .note("generated source: 'sent' is rows the scan returned to the engine (the source's own read is the "
            + "worker's, measured in the live check)");
  }

  private static long[] scanRows(QueryEngine e, String sql) throws Exception {
    try (BufferAllocator a = new RootAllocator()) {
      long t0 = System.nanoTime();
      try (RunningQuery q = e.execute(e.prepare(sql, QueryContext.ALL), List.of(), a, null)) {
        List<List<String>> rows = Fixture.read(q.result());
        long sent = q.scans().values().stream().mapToLong(s -> s.stats().rowsReturned.get()).sum();
        return new long[] {Long.parseLong(rows.get(0).get(0)), sent, (System.nanoTime() - t0) / 1_000_000};
      }
    }
  }

  /** W3: a GROUP BY that doesn't fit completes by spilling; Java heap grows < 64 MB. */
  private Workload w3(FlightTestSupport t) throws Exception {
    Path work = t.dir.resolve("w3");
    try (BufferAllocator a = new RootAllocator();
         QueryEngine e = new QueryEngine(t.fx.catalog, t.fx.sources, EngineSettings.defaults(work).withSlots(1)
             .withMemory(System.getProperty("hds.bench.w3memory", "128MB"), "20GB").withThreads(4))) {
      String sql = "SELECT order_id, customer_id, SUM(amount) AS total, COUNT(*) AS n FROM orders "
          + "GROUP BY order_id, customer_id ORDER BY total DESC, order_id LIMIT 10";
      System.gc();
      long heap0 = heapUsed();
      long retained0 = heapAfterGc();
      AtomicReference<Long> peak = new AtomicReference<>(heap0);
      AtomicReference<Long> retainedPeak = new AtomicReference<>(retained0);
      var sampler = Executors.newSingleThreadScheduledExecutor();
      sampler.scheduleAtFixedRate(() -> {
        peak.accumulateAndGet(heapUsed(), Math::max);
        retainedPeak.accumulateAndGet(heapAfterGc(), Math::max);
      }, 0, 20, TimeUnit.MILLISECONDS);
      long t0 = System.nanoTime();
      long spill;
      int rows;
      try (RunningQuery q = e.execute(e.prepare(sql, QueryContext.ALL), List.of(), a, null)) {
        rows = Fixture.read(q.result()).size();
        spill = q.maxSpillBytes();
      } finally {
        sampler.shutdownNow();
      }
      long ms = (System.nanoTime() - t0) / 1_000_000;
      return new Workload().metric("millis", ms).metric("rowsPerSecond", bigRows * 1000.0 / Math.max(1, ms))
          .metric("spillMb", spill / 1e6).metric("heapUsedGrowthMb", (peak.get() - heap0) / 1e6)
          .metric("heapGrowthMb", (retainedPeak.get() - retained0) / 1e6).metric("rows", rows)
          .target("heapGrowthMb", "<", 64).target("rows", "==", 10).target("spillMb", ">", 0)
          .note("heap growth is the heap kept after collections (heapUsedGrowthMb includes garbage); design: 50 M "
              + "rows with 512 MB; nightly: " + millions(bigRows) + " rows with "
              + System.getProperty("hds.bench.w3memory", "128MB") + ", the same ratio of data to memory or more");
    }
  }

  /**
   * W4: a dashboard's repeat query is answered by the result cache (design 5.5): first batch < 100 ms, and the cache
   * stays inside its disk budget. The engine reads through a {@link ResultCache} as on the server; the first run
   * fills the entry, 20 repeats warm up, then 200 measured repeats must all be hits with no new source read.
   */
  private Workload w4(FlightTestSupport t) throws Exception {
    String sql = "SELECT region, status, COUNT(*) AS n, SUM(amount) AS total FROM orders "
        + "WHERE order_date >= DATE '2020-01-01' GROUP BY region, status ORDER BY region, status";
    AtomicInteger opens = new AtomicInteger();
    ServiceSources counted = (entry, request, alloc) -> {
      opens.incrementAndGet();
      return t.fx.sources.open(entry, request, alloc);
    };
    long budget = 256L << 20;
    ResultCache.Settings settings = new ResultCache.Settings(t.dir.resolve("w4-cache"), budget, budget / 2,
        Duration.ofMinutes(10), Duration.ofDays(1));
    try (BufferAllocator a = new RootAllocator();
         ResultCache cache = new ResultCache(counted, settings, a, Clock.systemUTC());
         QueryEngine e = new QueryEngine(t.fx.catalog, cache, EngineSettings.defaults(t.dir.resolve("w4-work"))
             .withSlots(4).withMemory("256MB", "1GB"))) {
      long[] fill = firstBatch(e, sql, a);
      String fillHow = lastHow;
      long maxBytes = cache.stats().bytes();
      for (int i = 0; i < 20; i++) firstBatch(e, sql, a); // warm-up: a dashboard's repeats come to a warm server
      long[] first = new long[200];
      long[] total = new long[first.length];
      int hits = 0;
      for (int i = 0; i < first.length; i++) {
        long[] r = firstBatch(e, sql, a);
        first[i] = r[0];
        total[i] = r[1];
        if (ResultCache.HIT.equals(lastHow)) hits++;
        maxBytes = Math.max(maxBytes, cache.stats().bytes());
      }
      ResultCache.Stats s = cache.stats();
      return new Workload()
          .metric("firstBatchP50Ms", pct(first, 50)).metric("firstBatchP95Ms", pct(first, 95))
          .metric("totalP95Ms", pct(total, 95)).metric("fillFirstBatchMs", fill[0] / 1e6)
          .metric("fillTotalMs", fill[1] / 1e6).metric("repeats", first.length).metric("hits", hits)
          .metric("firstBatchP99Ms", pct(first, 99)).metric("firstBatchMaxMs", pct(first, 100))
          .metric("sourceOpens", opens.get()).metric("cacheMb", maxBytes / 1e6)
          .metric("budgetMb", s.budgetBytes() / 1e6).metric("overBudget", maxBytes > s.budgetBytes() ? 1 : 0)
          .target("firstBatchP95Ms", "<", 100).target("hits", "==", first.length).target("sourceOpens", "==", 1)
          .target("overBudget", "==", 0)
          .note("engine with the result cache in this JVM (no Flight round trip); first run " + fillHow
              + ", 20 warm-up repeats, then " + first.length + " measured; generated source, so the saving on a "
              + "worker is larger");
    }
  }

  private String lastHow;

  /** One run: nanos to the first batch and to the end; {@link #lastHow} is how the cache served the scan. */
  private long[] firstBatch(QueryEngine e, String sql, BufferAllocator a) throws Exception {
    long t0 = System.nanoTime();
    try (RunningQuery q = e.execute(e.prepare(sql, QueryContext.ALL), List.of(), a, null, 0, "analyst")) {
      ArrowReader r = q.result();
      r.loadNextBatch();
      long first = System.nanoTime() - t0;
      while (r.loadNextBatch()) {
        // drain
      }
      lastHow = q.historyScans().get(0).cache();
      return new long[] {first, System.nanoTime() - t0};
    }
  }

  /** W5: more than 1 M rows/s on one connection through the Flight SQL JDBC driver. */
  private Workload w5(FlightTestSupport t) throws Exception {
    String sql = "SELECT order_id, customer_id, region, status, product, quantity, unit_price, amount, order_date, "
        + "shipped FROM orders";
    long heap0 = heapUsed();
    long peak = heap0;
    long rows = 0;
    long t0 = System.nanoTime();
    try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", ""));
         Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
      while (rs.next()) {
        rows++;
        if ((rows & 0xFFFFF) == 0) peak = Math.max(peak, heapUsed());
      }
    }
    long ms = (System.nanoTime() - t0) / 1_000_000;
    double rate = rows * 1000.0 / Math.max(1, ms);
    return new Workload().metric("rows", rows).metric("millis", ms).metric("rowsPerSecond", rate)
        .metric("clientHeapGrowthMb", (peak - heap0) / 1e6)
        .target("rowsPerSecond", ">", 1_000_000).target("rows", "==", bigRows)
        .note("client and server in one JVM over loopback (plain text)");
  }

  /** W6: 100 queries from 10 users at once: no errors; each user's p95 within 2 x of the others'. */
  private Workload w6(FlightTestSupport t) throws Exception {
    String sql = "SELECT region, COUNT(*) AS n FROM orders WHERE quantity = ? GROUP BY region";
    int users = 10;
    int perUser = 10;
    long[][] ms = new long[users][perUser];
    AtomicInteger errors = new AtomicInteger();
    ExecutorService pool = Executors.newFixedThreadPool(users * perUser);
    List<Future<?>> all = new ArrayList<>();
    String url = t.jdbcUrl("analyst", "");
    long t0 = System.nanoTime();
    try {
      for (int u = 0; u < users; u++) {
        for (int k = 0; k < perUser; k++) {
          int uu = u;
          int kk = k;
          all.add(pool.submit(() -> {
            long s = System.nanoTime();
            try (Connection c = DriverManager.getConnection(url); PreparedStatement ps = c.prepareStatement(sql)) {
              ps.setInt(1, 1 + (uu * perUser + kk) % 19);
              try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                  // drain
                }
              }
            } catch (Exception e) {
              errors.incrementAndGet();
            }
            ms[uu][kk] = (System.nanoTime() - s) / 1_000_000;
          }));
        }
      }
      for (Future<?> f : all) f.get(10, TimeUnit.MINUTES);
    } finally {
      pool.shutdownNow();
    }
    long total = (System.nanoTime() - t0) / 1_000_000;
    double[] p95 = new double[users];
    for (int u = 0; u < users; u++) {
      long[] ns = Arrays.stream(ms[u]).map(x -> x * 1_000_000).toArray();
      p95[u] = pct(ns, 95);
    }
    double lo = Arrays.stream(p95).min().orElse(0);
    double hi = Arrays.stream(p95).max().orElse(0);
    return new Workload().metric("errors", errors.get()).metric("totalMillis", total)
        .metric("userP95MinMs", lo).metric("userP95MaxMs", hi).metric("spread", lo == 0 ? 0 : hi / lo)
        .target("spread", "<=", 2).target("errors", "==", 0)
        .note("10 users are 10 client groups on one account: the endpoint's per-user admission comes with CWDI-499");
  }

  /** W7: listing 500 services in under 100 ms with no pipeline loaded. */
  private Workload w7(FlightTestSupport t) throws Exception {
    for (int i = 0; i < 498; i++) {
      t.fx.publisher.publish(new Publisher.Request("main", "svc_" + i, null, "/public/bench/svc_" + i + ".hpl", "1",
          "Output", List.of(new PipelineField("id", PipelineFieldType.INTEGER, 9, 0, true),
          new PipelineField("name", PipelineFieldType.STRING, 40, null, false)), Map.of(), List.of(), List.of(),
          null, "bench", List.of(), List.of()));
    }
    int opened = t.scans.size();
    long[] ns = new long[20];
    int seen = 0;
    try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", ""))) {
      for (int i = 0; i < ns.length; i++) {
        long s = System.nanoTime();
        int n = 0;
        try (ResultSet rs = c.getMetaData().getTables(null, null, "%", null)) {
          while (rs.next()) n++;
        }
        ns[i] = System.nanoTime() - s;
        seen = n;
      }
    }
    return new Workload().metric("services", seen).metric("p50Ms", pct(ns, 50)).metric("p95Ms", pct(ns, 95))
        .metric("scansOpened", t.scans.size() - opened)
        .target("p95Ms", "<", 100).target("services", ">=", 500).target("scansOpened", "==", 0)
        .note("measured with the JDBC driver's getTables, round trip included");
  }

  /** W8: the source stops within 2 s of a cancel during a long read. */
  private Workload w8(FlightTestSupport t) throws Exception {
    GeneratedData before = t.fx.data.put("orders", GeneratedData.orders(50_000_000).throttle(20));
    try (BufferAllocator a = new RootAllocator()) {
      long[] stop = new long[5];
      for (int i = 0; i < stop.length; i++) {
        try (RunningQuery q = t.engine.execute(t.engine.prepare(
            "SELECT region, COUNT(*) AS n FROM orders GROUP BY region", QueryContext.ALL), List.of(), a, Duration.ZERO)) {
          Thread reader = new Thread(() -> {
            try {
              Fixture.read(q.result());
            } catch (Throwable ignored) {
              // cancelled
            }
          });
          reader.start();
          Thread.sleep(300);
          long at = System.nanoTime();
          q.cancel();
          reader.join(10_000);
          long stopped = q.scans().values().stream().mapToLong(s -> s.stats().stoppedAtNanos).max().orElse(0);
          stop[i] = stopped == 0 ? Long.MAX_VALUE / 2 : stopped - at;
        }
      }
      return new Workload().metric("stopP50Ms", pct(stop, 50)).metric("stopMaxMs", pct(stop, 100))
          .target("stopMaxMs", "<", 2000)
          .note("generated, throttled source; on a server the worker stops the pipeline (live check CWDI-513)");
    } finally {
      t.fx.data.put("orders", before);
    }
  }

  /** W9: 1,000 executions of one prepared statement build one plan; overhead per execution < 5 ms. */
  private Workload w9(FlightTestSupport t) throws Exception {
    String sql = "SELECT COUNT(*) AS n FROM customers WHERE segment = ?";
    long plans0 = t.engine.planner().plansBuilt();
    long[] ns = new long[1000];
    try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", ""));
         PreparedStatement ps = c.prepareStatement(sql)) {
      for (int i = 0; i < ns.length; i++) {
        ps.setString(1, i % 2 == 0 ? "Retail" : "SMB");
        long s = System.nanoTime();
        try (ResultSet rs = ps.executeQuery()) {
          while (rs.next()) {
            // one row
          }
        }
        ns[i] = System.nanoTime() - s;
      }
    }
    // the query's own work: one scan of the 100,000 customers, run 50 times in the engine alone (median)
    long[] engineNs = new long[50];
    try (BufferAllocator a = new RootAllocator()) {
      for (int i = 0; i < engineNs.length; i++) {
        long s = System.nanoTime();
        try (RunningQuery q = t.engine.execute(t.engine.prepare(sql, QueryContext.ALL),
            List.of(i % 2 == 0 ? "Retail" : "SMB"), a, null)) {
          Fixture.read(q.result());
        }
        engineNs[i] = System.nanoTime() - s;
      }
    }
    double work = pct(engineNs, 50);
    double overhead = Math.max(0, pct(ns, 50) - work);
    return new Workload().metric("plansBuilt", t.engine.planner().plansBuilt() - plans0)
        .metric("p50Ms", pct(ns, 50)).metric("p95Ms", pct(ns, 95)).metric("engineOnlyMs", work)
        .metric("overheadMs", overhead).target("overheadMs", "<", 5).target("plansBuilt", "<=", 1)
        .note("overhead = median round trip over Flight minus the median of the same query in the engine alone");
  }

  // ------------------------------------------------------------------ plumbing

  interface Body {
    Workload run() throws Exception;
  }

  private void run(String id, String name, Body body) {
    if (!selected(id)) return;
    Map<String, Object> r = new LinkedHashMap<>();
    r.put("id", id);
    r.put("name", name);
    long t0 = System.nanoTime();
    try {
      Workload w = body.run();
      r.put("metrics", w.metrics);
      r.put("targets", w.targets);
      List<String> failed = w.failed();
      r.put("pass", failed.isEmpty());
      if (!failed.isEmpty()) r.put("failed", failed);
      if (w.note != null) r.put("note", w.note);
    } catch (Throwable e) {
      r.put("pass", false);
      r.put("failed", List.of("error: " + e));
    }
    r.put("seconds", (System.nanoTime() - t0) / 1e9);
    System.out.println("BENCH " + r);
    results.add(r);
  }

  static final class Workload {
    final Map<String, Object> metrics = new LinkedHashMap<>();
    final List<Map<String, Object>> targets = new ArrayList<>();
    String note;

    Workload metric(String k, Number v) {
      metrics.put(k, v instanceof Double d ? Math.round(d * 1000) / 1000.0 : v);
      return this;
    }

    Workload target(String metric, String op, Number limit) {
      targets.add(Map.of("metric", metric, "op", op, "limit", limit));
      return this;
    }

    Workload note(String n) {
      this.note = n;
      return this;
    }

    List<String> failed() {
      List<String> out = new ArrayList<>();
      for (Map<String, Object> t : targets) {
        String m = (String) t.get("metric");
        double v = ((Number) metrics.get(m)).doubleValue();
        double l = ((Number) t.get("limit")).doubleValue();
        boolean ok = switch ((String) t.get("op")) {
          case "<" -> v < l;
          case "<=" -> v <= l;
          case ">" -> v > l;
          case ">=" -> v >= l;
          default -> v == l;
        };
        if (!ok) out.add(m + " = " + metrics.get(m) + ", target " + t.get("op") + " " + t.get("limit"));
      }
      return out;
    }
  }

  /** The p-th percentile of nanosecond samples, in milliseconds. */
  static double pct(long[] ns, int p) {
    long[] s = ns.clone();
    Arrays.sort(s);
    int i = Math.min(s.length - 1, Math.max(0, (int) Math.ceil(p / 100.0 * s.length) - 1));
    return Math.round(s[i] / 1e3) / 1e3;
  }

  /** Heap in use after the most recent collection, over all heap pools: what the query keeps, not its garbage. */
  static long heapAfterGc() {
    long sum = 0;
    for (var pool : ManagementFactory.getMemoryPoolMXBeans()) {
      if (pool.getType() == java.lang.management.MemoryType.HEAP && pool.getCollectionUsage() != null) {
        sum += pool.getCollectionUsage().getUsed();
      }
    }
    return sum;
  }

  static long heapUsed() {
    return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
  }

  private static String millions(long n) {
    return n % 1_000_000 == 0 ? n / 1_000_000 + " M" : String.valueOf(n);
  }
}
