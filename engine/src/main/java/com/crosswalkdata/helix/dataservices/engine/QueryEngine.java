package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.memory.BufferAllocator;

/**
 * The query engine (design section 4): Calcite plans, the service scans feed Arrow batches, and a warm, locked-down
 * executor instance runs the whole query with memory, thread and spill limits.
 *
 * <pre>
 *   PlannedQuery p = engine.prepare(sql, ctx);          // cached; types known before execution
 *   try (RunningQuery q = engine.execute(p, params, allocator, timeout)) {
 *     ArrowReader r = q.result();                       // q.cancel() from any thread
 *   }
 * </pre>
 */
public final class QueryEngine implements AutoCloseable {
  /** The SQL clients send, at DEBUG (JUL FINE) on this logger; the sandbox can show it with --log-sql. */
  public static final String SQL_LOGGER = "com.crosswalkdata.helix.dataservices.sql";
  private static final System.Logger SQL_LOG = System.getLogger(SQL_LOGGER);

  private final ServiceCatalog catalog;
  private final ServiceSources sources;
  private final EngineSettings settings;
  private final QueryPlanner planner;
  private final ExecutorPool pool;
  private final Admission admission;
  private volatile QueryHistory history = QueryHistory.NONE;
  private final ScheduledExecutorService timer = Executors.newScheduledThreadPool(1, r -> {
    Thread t = new Thread(r, "hds-engine-timer");
    t.setDaemon(true);
    return t;
  });

  public QueryEngine(ServiceCatalog catalog, ServiceSources sources, EngineSettings settings)
      throws SQLException, IOException {
    this.catalog = catalog;
    this.sources = sources;
    this.settings = settings;
    this.planner = new QueryPlanner(catalog, settings.planCacheSize());
    this.pool = new ExecutorPool(settings);
    this.admission = new Admission(settings.slots(), settings.maxPerUser(), settings.maxPerService(),
        settings.admissionWait());
  }

  public QueryPlanner planner() {
    return planner;
  }

  public EngineSettings settings() {
    return settings;
  }

  /** Executor instances started so far (slots, plus replacements). */
  public long executorInstancesStarted() {
    return pool.instancesStarted.get();
  }

  public int freeSlots() {
    return pool.freeSlots();
  }

  /** Where finished queries are recorded (CWDI-499); none by default. */
  public QueryHistory history() {
    return history;
  }

  public void history(QueryHistory h) {
    this.history = h == null ? QueryHistory.NONE : h;
  }

  private final java.util.concurrent.ConcurrentMap<Long, RunningQuery> live = new java.util.concurrent.ConcurrentHashMap<>();

  /** The queries running now, oldest first, as administrators see them (CWDI-501). */
  public List<RunningQuery.Live> live() {
    return live.values().stream().map(RunningQuery::live)
        .sorted(java.util.Comparator.comparing(RunningQuery.Live::started)).toList();
  }

  /**
   * Cancels a running query (an administrator's cancel, CWDI-501).
   *
   * @return what it was, or empty when no such query runs
   */
  public Optional<RunningQuery.Live> cancel(long queryId) {
    RunningQuery rq = live.get(queryId);
    if (rq == null) return Optional.empty();
    RunningQuery.Live was = rq.live();
    rq.cancel();
    return Optional.of(was);
  }

  /** Queries running now (admitted, not yet closed). */
  public int runningQueries() {
    return admission.running();
  }

  /** Queries waiting in the admission queue now. */
  public int queuedQueries() {
    return admission.queued();
  }

  /** Parses, validates and plans; the result and parameter types are known from here on. */
  public PlannedQuery prepare(String sql, QueryContext ctx) {
    SQL_LOG.log(System.Logger.Level.DEBUG, "SQL in project {0}: {1}", ctx.defaultProject(), sql);
    return planner.plan(sql, ctx);
  }

  /**
   * Admits the query (waits up to the queue timeout for room under the global, per-user and per-service limits, else
   * HDS-BUSY), starts its scans and returns its handle. Nothing in here waits for a
   * source; execution happens in {@link RunningQuery#result()}.
   *
   * @param timeout statement timeout; null for the default, zero for none
   */
  public RunningQuery execute(PlannedQuery plan, List<Object> params, BufferAllocator allocator, Duration timeout)
      throws IOException, SQLException {
    return execute(plan, params, allocator, timeout, 0);
  }

  /**
   * As {@link #execute(PlannedQuery, List, BufferAllocator, Duration)}, returning at most {@code maxRows} rows (JDBC
   * setMaxRows: exactly that many when there are more; 0 for no limit). When only projections and fully pushed filters
   * lie between the one scan and the result, the limit also goes to the scan, so a 200-row preview no longer runs the
   * whole pipeline.
   */
  public RunningQuery execute(PlannedQuery plan, List<Object> params, BufferAllocator allocator, Duration timeout,
                              long maxRows) throws IOException, SQLException {
    return execute(plan, params, allocator, timeout, maxRows, null);
  }

  /** As {@link #execute(PlannedQuery, List, BufferAllocator, Duration, long)}, for a query of {@code user}. */
  public RunningQuery execute(PlannedQuery plan, List<Object> params, BufferAllocator allocator, Duration timeout,
                              long maxRows, String user) throws IOException, SQLException {
    if (maxRows < 0) throw new EngineException("HDS-SQL-PARAMETERS", "max rows cannot be negative");
    if (params.size() != plan.parameterCount()) {
      throw new EngineException("HDS-SQL-PARAMETERS", "the query has " + plan.parameterCount()
          + " parameters but " + params.size() + " values were given");
    }
    for (PlannedQuery.ScanPlan sp : plan.scans()) {
      var d = sp.service().definition();
      if (QueryContext.isDraft(sp.service())) continue; // a draft is not in the catalog
      Optional<ServiceCatalog.Entry> now = catalog.get(d.project(), d.name());
      if (now.isEmpty() || !now.get().stamp().equals(sp.service().stamp())) {
        throw new EngineException("HDS-STALE", "the service " + d.qualifiedName()
            + " was changed or unpublished since this query was prepared; prepare it again");
      }
    }
    List<Object> normalised = params.stream().map(QueryEngine::normalise).toList();
    java.util.Set<String> services = new java.util.LinkedHashSet<>();
    plan.scans().forEach(sp -> services.add(sp.service().definition().qualifiedName()));
    long asked = System.nanoTime();
    Admission.Ticket ticket = admission.admit(user, services);
    long queueMillis = (System.nanoTime() - asked) / 1_000_000;
    ExecutorPool.Lease lease;
    try {
      lease = pool.acquire(); // admission keeps at most one query per slot, so a slot is free or freeing
    } catch (SQLException | RuntimeException e) {
      ticket.close();
      throw e;
    }
    RunningQuery rq = new RunningQuery(plan, params, lease, allocator, settings.resultBatchRows(), maxRows, ticket);
    rq.queueMillis = queueMillis;
    rq.user = user;
    live.put(rq.id, rq);
    rq.onClosed = () -> live.remove(rq.id);
    try {
      Duration t = timeout == null ? settings.defaultTimeout() : timeout;
      if (!t.isZero() && !t.isNegative()) {
        rq.timeoutTask = timer.schedule(rq::timeout, t.toMillis(), TimeUnit.MILLISECONDS);
      }
      for (PlannedQuery.ScanPlan sp : plan.scans()) {
        ScanRequest request = sp.request().withResolvedParams(normalised);
        if (maxRows > 0 && plan.scans().size() == 1 && sp.rootRowForRow()
            && (request.limit() == null || request.limit() > maxRows)) {
          request = request.withLimit(maxRows);
        }
        rq.addScan(sp.relation(), request, user == null ? sources.open(sp.service(), request, allocator)
            : sources.open(sp.service(), request, allocator, user));
      }
      rq.startSpillMonitor(timer);
      return rq;
    } catch (IOException | RuntimeException e) {
      rq.close();
      throw e;
    }
  }

  /** Normalises a bound value for source filters: Long for integers, BigDecimal for numbers, epoch days for dates. */
  public static Object normalise(Object v) {
    if (v instanceof org.apache.arrow.vector.util.Text t) return t.toString();
    if (v instanceof Integer i) return i.longValue();
    if (v instanceof Short i) return i.longValue();
    if (v instanceof Byte i) return i.longValue();
    if (v instanceof Double d) return BigDecimal.valueOf(d);
    if (v instanceof Float d) return new BigDecimal(d.toString());
    if (v instanceof LocalDate d) return (int) d.toEpochDay();
    if (v instanceof java.sql.Date d) return (int) d.toLocalDate().toEpochDay();
    return v;
  }

  @Override
  public void close() {
    timer.shutdownNow();
    pool.close();
  }

  /** Lists for tests: what each scan of a finished query was asked. */
  static List<String> describe(RunningQuery q) {
    List<String> out = new ArrayList<>();
    q.plan().scans().forEach(s -> out.add(s.request().toString()));
    return out;
  }
}
