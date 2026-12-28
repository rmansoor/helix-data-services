package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.RunningQuery;
import com.crosswalkdata.helix.dataservices.engine.EngineException;
import com.crosswalkdata.helix.dataservices.engine.EngineSettings;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import com.crosswalkdata.helix.dataservices.engine.ServiceSources;
import com.crosswalkdata.helix.dataservices.flight.HelixFlightServer;
import com.crosswalkdata.helix.dataservices.flight.HelixFlightSqlProducer;
import com.crosswalkdata.helix.dataservices.flight.SessionTokens;
import com.crosswalkdata.helix.dataservices.flight.SignInGuard;
import com.crosswalkdata.helix.dataservices.tray.TrayServiceSources;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;

/**
 * Helix Data Services running inside the Helix server: the catalog over the repository, the query engine, Tray scans
 * and the Flight SQL endpoint. One per server, made by {@link DataServicesLifecycle}.
 */
final class DataServicesRuntime implements AutoCloseable {

  private static final Logger LOG = Logger.getLogger(DataServicesRuntime.class.getName());
  private static volatile DataServicesRuntime current;

  final PluginSettings settings;
  final ServiceCatalog catalog;
  final PlatformAccess access;
  private final HelixServer server;
  private final RepositoryDefinitionStore store;
  private final Path work;
  private final BufferAllocator allocator;
  private final QueryEngine engine;
  /** The result cache (CWDI-497); null when cache.enabled=false. */
  private final com.crosswalkdata.helix.dataservices.engine.ResultCache cache;
  private final HelixFlightServer flight;
  private final ScheduledExecutorService poller;

  /** Where the engine records finished queries. */
  /**
   * What a catalog change does with the cache on: published again, changed or unpublished, the service's cached scans
   * go (they would no longer match anyway), and the change is still audited. Neither part can stop the other.
   */
  static ServiceCatalog.ChangeListener changes(ServiceCatalog.ChangeListener audit,
                                               com.crosswalkdata.helix.dataservices.engine.ResultCache cache) {
    return (change, e) -> {
      try {
        cache.invalidate(e.definition().qualifiedName());
      } catch (RuntimeException x) {
        LOG.log(Level.WARNING, "Data services: the result cache of " + e.definition().qualifiedName()
            + " could not be dropped", x);
      }
      audit.changed(change, e);
    };
  }

  /** The REST query API (CWDI-496): this engine, each query as the signed-in caller over what they may see. */
  RestQueries rest() {
    return new RestQueries(engine, catalog, access::context, allocator);
  }

  /** The result cache, or null when it is off. */
  com.crosswalkdata.helix.dataservices.engine.ResultCache cache() {
    return cache;
  }

  com.crosswalkdata.helix.dataservices.engine.QueryHistory history() {
    return engine.history();
  }

  /** The running instance, or null when the endpoint is off or not started (yet). */
  static DataServicesRuntime current() {
    return current;
  }

  static synchronized DataServicesRuntime start(HelixServer server, PluginSettings settings, Path work)
      throws Exception {
    stopCurrent();
    current = new DataServicesRuntime(server, settings, work);
    return current;
  }

  static synchronized void stopCurrent() {
    DataServicesRuntime r = current;
    current = null;
    if (r != null) r.close();
  }

  private DataServicesRuntime(HelixServer server, PluginSettings settings, Path work) throws Exception {
    this.server = server;
    this.settings = settings;
    this.work = work;
    Files.createDirectories(work);
    store = new RepositoryDefinitionStore(server.repository(), server);
    catalog = new ServiceCatalog(store, new ProjectList(settings.projects()));
    catalog.build(snapshot());
    PublishAudit publishAudit = new PublishAudit(server);
    catalog.onChange(publishAudit); // after the start-up build: only changes from now on are audited
    catalog.writeSnapshot(snapshot());
    if (!catalog.problems().isEmpty()) {
      LOG.log(Level.WARNING, "Data services catalog: {0}", String.join("; ", catalog.problems()));
    }
    access = new PlatformAccess(server, catalog, Duration.ofSeconds(60), Clock.systemUTC());
    allocator = new RootAllocator();
    BufferAllocator engineAllocator = allocator;
    ServiceSources scans = sources(settings);
    if (settings.cacheEnabled()) {
      cache = new com.crosswalkdata.helix.dataservices.engine.ResultCache(scans,
          new com.crosswalkdata.helix.dataservices.engine.ResultCache.Settings(work.resolve("cache"),
              settings.cacheBudget(), settings.cacheMaxEntry(), settings.cacheTtl(), settings.cacheMaxTtl()),
          allocator, Clock.systemUTC());
      // The catalog has one listener: it keeps the audit and drops the service's entries.
      catalog.onChange(changes(publishAudit, cache));
      scans = cache;
    } else {
      cache = null;
    }
    engine = new QueryEngine(catalog, scans, EngineSettings.defaults(work.resolve("engine"))
        .withSlots(settings.slots()).withMemory(settings.memoryLimit(), settings.maxTempSize())
        .withThreads(settings.threads()).withTimeouts(settings.statementTimeout(), settings.queueTimeout())
        .withAdmission(settings.maxPerUser(), settings.maxPerService()));
    engine.history(new QueryAudit(new com.crosswalkdata.helix.dataservices.engine.FileQueryHistory(
        work.resolve("history"), settings.historyDays(), Clock.systemUTC()), server));
    HelixFlightServer started = null;
    try {
      started = new HelixFlightServer(engine, catalog, new PlatformSignIn(server, access),
          HelixFlightServer.Settings.tls(settings.host(), settings.port(), settings.certificateChain(),
              settings.privateKey()).with(SignInGuard.defaults(), SessionTokens.defaults())
              .with(HelixFlightSqlProducer.Limits.defaults().withIdleStream(settings.idleStream())), engineAllocator)
          .start();
    } catch (Exception e) {
      engine.close();
      if (cache != null) cache.close();
      allocator.close();
      throw e;
    }
    flight = started;
    poller = Executors.newSingleThreadScheduledExecutor(r -> {
      Thread t = new Thread(r, "helix-data-services-catalog");
      t.setDaemon(true);
      return t;
    });
    long every = settings.refresh().toSeconds();
    poller.scheduleWithFixedDelay(this::refresh, every, every, TimeUnit.SECONDS);
    LOG.log(Level.INFO, "Helix Data Services: Flight SQL listening on {0}:{1} (TLS), {2} service(s) in {3} "
        + "project(s), scans {4}", new Object[] {settings.host(), String.valueOf(flight.port()),
        catalog.list(null, null, e -> true).size(), catalog.projects().names().size(),
        ("auto".equals(settings.scanSource()) ? "as server runs when offered, else " : "")
            + (settings.tray() == null ? "none (tray.url not set)" : "on Tray " + settings.tray())});
  }

  int port() {
    return flight.port();
  }

  // ------------------------------------------------------------------ administration (CWDI-501)

  /** What the administrators' page works with. */
  Administration administration() {
    return new AdminActions(catalog, store, new AdminActions.Queries() {
      @Override
      public List<RunningQuery.Live> live() {
        return engine.live();
      }

      @Override
      public java.util.Optional<RunningQuery.Live> cancel(long id) {
        return engine.cancel(id);
      }

      @Override
      public int queued() {
        return engine.queuedQueries();
      }
    }, engine::history, server, () -> catalog.writeSnapshot(snapshot()), cache);
  }

  /** Studio Pipelines' data service panel (CWDI-500). */
  Authoring authoring() {
    return new Authoring(server, catalog, store, this::testDraft, engine::history,
        () -> catalog.writeSnapshot(snapshot()), Clock.systemUTC(), cache);
  }

  /** Runs a test query on a draft for its author: their own visible services plus the draft, at most maxRows rows. */
  Authoring.TestRun testDraft(ServiceCatalog.Entry draft, String sql, String user, int maxRows, Duration timeout) {
    long t0 = System.nanoTime();
    com.crosswalkdata.helix.dataservices.engine.PlannedQuery plan;
    try {
      plan = engine.prepare(sql, access.context(user).withDraft(draft));
    } catch (EngineException e) {
      return failed(e, null, (System.nanoTime() - t0) / 1_000_000, 0, 0, 0, List.of());
    }
    long planMs = (System.nanoTime() - t0) / 1_000_000;
    if (plan.parameterCount() > 0) {
      return failed(new EngineException("HDS-SQL-PARAMETERS", "a test query takes no parameters (?)"), plan.explain(),
          planMs, 0, 0, 0, List.of());
    }
    List<String> names = new java.util.ArrayList<>();
    List<String> types = new java.util.ArrayList<>();
    plan.resultSchema().getFields().forEach(f -> {
      names.add(f.getName());
      types.add(f.getType().toString());
    });
    long t1 = System.nanoTime();
    try (BufferAllocator child = allocator.newChildAllocator("draft-test", 0, Long.MAX_VALUE);
         RunningQuery rq = engine.execute(plan, List.of(), child, timeout, maxRows + 1L, user)) {
      List<List<Object>> rows = new java.util.ArrayList<>();
      try {
        org.apache.arrow.vector.ipc.ArrowReader r = rq.result();
        org.apache.arrow.vector.VectorSchemaRoot root = r.getVectorSchemaRoot();
        while (r.loadNextBatch()) {
          for (int i = 0; i < root.getRowCount(); i++) {
            List<Object> row = new java.util.ArrayList<>(root.getFieldVectors().size());
            for (org.apache.arrow.vector.FieldVector v : root.getFieldVectors()) row.add(jsonValue(v.getObject(i)));
            rows.add(row);
          }
        }
      } catch (Throwable e) {
        EngineException ee = rq.translate(e);
        return failed(ee, plan.explain(), planMs, rq.queueMillis(), (System.nanoTime() - t1) / 1_000_000,
            rowsRead(rq), rq.historyScans());
      }
      boolean more = rows.size() > maxRows;
      if (more) rows = rows.subList(0, maxRows);
      return new Authoring.TestRun("OK", null, names, types, rows, more, plan.explain(), planMs, rq.queueMillis(),
          (System.nanoTime() - t1) / 1_000_000, rowsRead(rq), rows.size(), rq.historyScans());
    } catch (EngineException e) {
      return failed(e, plan.explain(), planMs, 0, (System.nanoTime() - t1) / 1_000_000, 0, List.of());
    } catch (java.io.IOException | java.sql.SQLException e) {
      return failed(new EngineException("HDS-SCAN-FAILED", e.getMessage()), plan.explain(), planMs, 0,
          (System.nanoTime() - t1) / 1_000_000, 0, List.of());
    }
  }

  private static long rowsRead(RunningQuery rq) {
    return rq.scans().values().stream().mapToLong(s -> s.stats().rowsRead.get()).sum();
  }

  private static Authoring.TestRun failed(EngineException e, String explain, long planMs, long queueMs, long runMs,
                                          long read, List<com.crosswalkdata.helix.dataservices.engine.QueryHistory.Scan> scans) {
    return new Authoring.TestRun(e.code(), e.getMessage(), List.of(), List.of(), List.of(), false, explain, planMs,
        queueMs, runMs, read, 0, scans);
  }

  /** A cell for JSON: numbers and booleans as they are, binary as its size, everything else as text. */
  static Object jsonValue(Object v) {
    if (v == null || v instanceof Number || v instanceof Boolean) return v;
    if (v instanceof byte[] b) return "(" + b.length + " bytes)";
    return v.toString();
  }

  private Path snapshot() {
    return work.resolve("catalog-snapshot.json");
  }

  /** Looks for changed definition files; the repository sends no change events. */
  void refresh() {
    try {
      if (catalog.refresh()) {
        catalog.writeSnapshot(snapshot());
        LOG.log(Level.INFO, "Data services catalog updated: {0} service(s)", catalog.list(null, null, e -> true).size());
      }
    } catch (RuntimeException e) {
      LOG.log(Level.WARNING, "Data services catalog refresh failed: {0}", e.toString());
    }
  }

  static ServiceSources sources(PluginSettings s) {
    ServiceSources tray = traySources(s);
    if (!"auto".equals(s.scanSource())) {
      return tray;
    }
    try {
      // CWDI-513: runs of this server when Studio Pipelines offers them; looked up for every scan
      return new ServerRunSources(ServerRunSources::offered, tray, s.scanMaxRows(), s.scanMaxBytes(),
          s.scanMaxSeconds(), s.scanStartTimeout());
    } catch (LinkageError e) {
      LOG.log(Level.INFO, "Data services: this server''s helix-plugin-core has no scans as server runs ({0}); "
          + "scans go to tray.url", e.toString());
      return tray;
    }
  }

  /** Scans straight to Tray ({@code tray.url}), or none when it isn't set. */
  static ServiceSources traySources(PluginSettings s) {
    if (s.tray() == null) {
      return (service, request, allocator) -> {
        throw new EngineException("HDS-SCAN-UNAVAILABLE", "service " + service.definition().qualifiedName()
            + " can't be read: this server offers no scans as server runs (Studio Pipelines with runs on workers), "
            + "and Tray is not configured for data services (tray.url and tray.token in " + PluginSettings.FILE + ")");
      };
    }
    String token = s.trayToken();
    HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    return new TrayServiceSources(new TrayServiceSources.Settings(s.tray(), () -> token, "repository",
        s.trayRepository(), s.scanMaxRows(), s.scanMaxBytes(), s.scanMaxSeconds(), s.scanStartTimeout()), http);
  }

  @Override
  public void close() {
    poller.shutdownNow();
    try {
      flight.close();
    } catch (Exception e) {
      LOG.log(Level.WARNING, "Data services: Flight SQL endpoint did not stop cleanly: {0}", e.toString());
    }
    engine.close();
    if (cache != null) cache.close();
    allocator.close();
    LOG.info("Helix Data Services stopped");
  }
}
