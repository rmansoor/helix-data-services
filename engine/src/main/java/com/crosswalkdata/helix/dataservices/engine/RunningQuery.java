package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.duckdb.DuckDBResultSet;

/**
 * One query from admission to close. The handle exists before anything can block (CWDI-489 design change 4):
 * {@link #cancel()} works from any thread at any time, stops every scan at its source and interrupts the executor.
 * Read {@link #result()} on the query's own thread; always {@link #close()}.
 */
public final class RunningQuery implements AutoCloseable {
  private static final AtomicLong IDS = new AtomicLong();

  public final long id = IDS.incrementAndGet();
  private final PlannedQuery plan;
  private final List<Object> params;
  private final ExecutorPool.Lease lease;
  private final AutoCloseable admission;
  private final BufferAllocator allocator;
  private final int batchRows;
  private final long maxRows;
  private final Map<String, ServiceScan> scans = new LinkedHashMap<>();
  private final List<ArrowArrayStream> streams = new ArrayList<>();
  private final AtomicLong maxSpillBytes = new AtomicLong();
  ScheduledFuture<?> timeoutTask;
  /** How long the query waited for admission, in milliseconds. */
  volatile long queueMillis;
  private ScheduledFuture<?> spillMonitor;
  private volatile String stopCode;
  private volatile long cancelledAtNanos;
  private volatile PreparedStatement statement;
  private ResultSet resultSet;
  private ArrowReader result;
  private boolean failedInExecutor;
  private boolean closed;
  /** Told once when the query is closed (the engine's list of running queries). */
  volatile Runnable onClosed;
  /** Who runs it and since when, for the list of running queries (CWDI-501). */
  volatile String user;
  final java.time.Instant started = java.time.Instant.now();
  /** Not {@code this}: result() holds this monitor while the executor runs, and cancel must not wait for it. */
  private final Object stopLock = new Object();

  RunningQuery(PlannedQuery plan, List<Object> params, ExecutorPool.Lease lease, BufferAllocator allocator,
               int batchRows, long maxRows, AutoCloseable admission) {
    this.admission = admission;
    this.maxRows = maxRows;
    this.plan = plan;
    this.params = params;
    this.lease = lease;
    this.allocator = allocator;
    this.batchRows = batchRows;
  }

  /** The scan request each scan was started with (after parameters and max rows). */
  private final Map<String, ScanRequest> requests = new LinkedHashMap<>();

  public Map<String, ScanRequest> requests() {
    return requests;
  }

  void addScan(String relation, ScanRequest request, ServiceScan scan) {
    requests.put(relation, request);
    scans.put(relation, scan);
  }

  public PlannedQuery plan() {
    return plan;
  }

  /** The scans by executor relation name. */
  public Map<String, ServiceScan> scans() {
    return scans;
  }

  public long queueMillis() {
    return queueMillis;
  }

  /** The history's view of the scans: what each was asked and what it did. No values: they show as {@code ?}. */
  public List<QueryHistory.Scan> historyScans() {
    List<QueryHistory.Scan> out = new ArrayList<>();
    for (PlannedQuery.ScanPlan sp : plan.scans()) {
      ServiceScan s = scans.get(sp.relation());
      ScanRequest r = requests.get(sp.relation());
      out.add(new QueryHistory.Scan(sp.service().definition().qualifiedName(),
          s == null ? 0 : s.stats().rowsRead.get(), s != null && s.stats().finished, s == null ? null : HistoryRedaction.pushDown(s.stats().pushDown),
          sp.notPushed().stream().map(HistoryRedaction::sql).toList(), r == null ? null : r.limit(), r == null ? 0 : r.filters().size(),
          sp.service().definition().pipeline().version(), s == null ? null : s.stats().cache));
    }
    return out;
  }

  /** The history outcome of a query whose result was cut at a scan's row limit (CWDI-517). */
  public static final String CUT_OUTCOME = "WARN-ROW-LIMIT";

  /**
   * The warning for a result that a scan cut at its row limit (CWDI-517): which services' scans stopped there. Null
   * for a whole result. Ask after the result has ended: a scan says it was cut when its source's end comes.
   */
  public String cutWarning() {
    List<String> cut = new ArrayList<>();
    for (PlannedQuery.ScanPlan sp : plan.scans()) {
      ServiceScan s = scans.get(sp.relation());
      String name = sp.service().definition().qualifiedName();
      if (s != null && s.stats().cut && !cut.contains(name)) cut.add(name);
    }
    if (cut.isEmpty()) return null;
    return "the result is cut: the scan of " + String.join(" and of ", cut) + " stopped at its row limit, so only "
        + "the rows read up to there are in it";
  }

  public long maxSpillBytes() {
    return maxSpillBytes.get();
  }

  public long cancelledAtNanos() {
    return cancelledAtNanos;
  }

  /**
   * Registers the scans, runs the statement and returns the result stream. Blocking operators (GROUP BY, ORDER BY)
   * do their work in here. Throws {@link EngineException}; errors while reading batches go through
   * {@link #translate(Throwable)}.
   */
  public synchronized ArrowReader result() {
    if (result != null) return result;
    checkStopped();
    try {
      if (plan.explainOnly()) {
        statement = lease.connection.prepareStatement(
            "SELECT CAST(unnest(string_split(?, chr(10))) AS VARCHAR) AS \"PLAN\"");
        statement.setString(1, plan.explain());
      } else {
        for (PlannedQuery.ScanPlan sp : plan.scans()) {
          ServiceScan scan = scans.get(sp.relation());
          checkSchema(sp, scan.reader());
          ArrowArrayStream stream = ArrowArrayStream.allocateNew(allocator);
          streams.add(stream);
          Data.exportArrayStream(allocator, scan.reader(), stream);
          lease.connection.registerArrowStream(sp.sourceRelation(), stream);
        }
        statement = lease.connection.prepareStatement(maxRows > 0 ? plan.duckSql() + "\nLIMIT " + maxRows
            : plan.duckSql());
        try {
          for (int i = 0; i < plan.duckParamOrder().size(); i++) {
            statement.setObject(i + 1, toJdbc(params.get(plan.duckParamOrder().get(i))));
          }
        } catch (SQLException e) {
          throw new EngineException("HDS-SQL-PARAMETERS", "a parameter value does not fit: " + e.getMessage(), e);
        }
      }
      checkStopped();
      resultSet = statement.executeQuery();
      result = (ArrowReader) ((DuckDBResultSet) resultSet).arrowExportStream(allocator, batchRows);
      return result;
    } catch (Throwable e) {
      throw translate(e);
    }
  }

  private void checkSchema(PlannedQuery.ScanPlan sp, ArrowReader reader) throws IOException {
    Schema expected = ArrowTypes.sourceSchema(sp.service().definition(), sp.request().columns());
    Schema actual = reader.getVectorSchemaRoot().getSchema();
    boolean ok = expected.getFields().size() == actual.getFields().size();
    for (int i = 0; ok && i < expected.getFields().size(); i++) {
      Field e = expected.getFields().get(i);
      Field a = actual.getFields().get(i);
      ok = e.getName().equalsIgnoreCase(a.getName()) && e.getType().equals(a.getType());
    }
    if (!ok) {
      throw new EngineException("HDS-SCAN-SCHEMA", "the scan of " + sp.service().definition().qualifiedName()
          + " sent " + actual + " but the published service has " + expected + "; publish the service again");
    }
  }

  private void checkStopped() {
    String code = stopCode;
    if (code != null) throw stopped(code, null);
  }

  private EngineException stopped(String code, Throwable cause) {
    return code.equals("HDS-TIMEOUT")
        ? new EngineException(code, "the query ran longer than its timeout and was stopped", cause)
        : new EngineException(code, "the query was cancelled", cause);
  }

  /**
   * What the administrators' list shows of a running query (CWDI-501): never values, so the SQL has its literals as
   * {@code ?}.
   */
  public record Live(long id, String user, java.time.Instant started, List<String> services, String phase,
                     long rowsRead, long spillBytes, String sql) {}

  public Live live() {
    List<String> services = plan.scans().stream().map(sp -> sp.service().definition().qualifiedName()).toList();
    long read = 0;
    boolean allFinished = !scans.isEmpty();
    for (ServiceScan s : scans.values()) {
      read += s.stats().rowsRead.get();
      allFinished &= s.stats().finished;
    }
    String phase = stopCode != null ? "stopping" : allFinished ? "sending" : "scanning";
    return new Live(id, user, started, services, phase, read, maxSpillBytes.get(), HistoryRedaction.sql(plan.sql()));
  }

  /** Cancels the query: every scan stops at its source and the executor is interrupted. */
  public void cancel() {
    stop("HDS-CANCELLED");
  }

  void timeout() {
    stop("HDS-TIMEOUT");
  }

  private void stop(String code) {
    synchronized (stopLock) {
      if (stopCode == null) {
        stopCode = code;
        cancelledAtNanos = System.nanoTime();
      }
    }
    for (ServiceScan s : scans.values()) {
      try {
        s.cancel();
      } catch (RuntimeException ignored) {
        // keep stopping the others
      }
    }
    PreparedStatement st = statement;
    if (st != null) {
      try {
        st.cancel();
      } catch (SQLException ignored) {
        // already finished
      }
    }
  }

  /** Turns anything thrown while running or reading the query into an {@link EngineException} with the right code. */
  public EngineException translate(Throwable e) {
    if (e instanceof EngineException ee && !"HDS-EXECUTE".equals(ee.code())) {
      if (stopCode != null && ee.code().startsWith("HDS-SCAN")) return stopped(stopCode, e);
      return ee;
    }
    if (stopCode != null) return stopped(stopCode, e);
    String msg = message(e);
    String lower = msg.toLowerCase(Locale.ROOT);
    if (lower.contains("out of memory") || lower.contains("max_temp_directory_size")
        || lower.contains("could not allocate")) {
      return new EngineException("HDS-RESOURCES", "the query needs more memory or spill space than allowed: "
          + firstLine(msg.replaceFirst(".*HDS-SCAN-FAILED:?\\s*", "")), e);
    }
    if (msg.contains("HDS-ROW-LIMIT")) {
      return new EngineException("HDS-ROW-LIMIT", firstLine(msg.replaceFirst("(?s).*?HDS-ROW-LIMIT:?\\s*", "")), e);
    }
    // CWDI-620: a scan refused for a known reason keeps that reason's code (no free worker slot, not allowed).
    for (String code : new String[] {"HDS-BUSY", "HDS-PERMISSION"}) {
      if (msg.contains(code + ": the scan of ")) {
        return new EngineException(code, firstLine(msg.replaceFirst("(?s).*?" + code + ":?\\s*", "")), e);
      }
    }
    if (msg.contains("HDS-SCAN-FAILED")) {
      return new EngineException("HDS-SCAN-FAILED", firstLine(msg.replaceFirst("(?s).*?HDS-SCAN-FAILED:?\\s*", "")),
          e);
    }
    failedInExecutor = true;
    return new EngineException("HDS-EXECUTE", firstLine(msg), e);
  }

  private static String message(Throwable e) {
    StringBuilder b = new StringBuilder();
    for (Throwable t = e; t != null && b.length() < 2000; t = t.getCause()) {
      if (t.getMessage() != null) b.append(t.getMessage()).append(" | ");
    }
    return b.toString();
  }

  private static String firstLine(String s) {
    return s.lines().filter(l -> !l.isBlank()).findFirst().orElse(s).replaceAll("\\s*\\|\\s*$", "").trim();
  }

  void startSpillMonitor(java.util.concurrent.ScheduledExecutorService timer) {
    java.nio.file.Path dir = lease.slot.tempDir;
    spillMonitor = timer.scheduleAtFixedRate(
        () -> maxSpillBytes.accumulateAndGet(ExecutorPool.treeSize(dir), Math::max), 0, 25,
        java.util.concurrent.TimeUnit.MILLISECONDS);
  }

  static Object toJdbc(Object v) {
    if (v instanceof org.apache.arrow.vector.util.Text t) return t.toString();
    return v;
  }

  @Override
  public void close() {
    synchronized (this) {
      if (closed) return;
      closed = true;
    }
    Runnable told = onClosed;
    if (told != null) told.run();
    if (timeoutTask != null) timeoutTask.cancel(false);
    if (spillMonitor != null) spillMonitor.cancel(false);
    for (AutoCloseable c : List.<AutoCloseable>of(
        () -> { if (result != null) result.close(); },
        () -> { if (resultSet != null) resultSet.close(); },
        () -> { if (statement != null) statement.close(); })) {
      try {
        c.close();
      } catch (Exception ignored) {
        // best effort
      }
    }
    lease.broken |= failedInExecutor;
    lease.close();
    try {
      if (admission != null) admission.close();
    } catch (Exception ignored) {
      // the ticket's close doesn't fail
    }
    for (ServiceScan s : scans.values()) {
      if (!s.stats().finished) s.cancel();
      try {
        s.close();
      } catch (RuntimeException ignored) {
        // best effort
      }
    }
    for (ArrowArrayStream s : streams) {
      try {
        s.close();
      } catch (RuntimeException ignored) {
        // already released by the executor
      }
    }
  }
}
