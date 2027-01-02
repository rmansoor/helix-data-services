package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.platform.access.PlatformAccess;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.engine.ArrowTypes;
import com.crosswalkdata.helix.dataservices.engine.ServiceScan;
import com.crosswalkdata.helix.dataservices.engine.ServiceSources;
import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;
import com.crosswalkdata.helix.dataservices.pushdown.WorkerPushDown;
import com.crosswalkdata.helix.dataservices.tray.TrayServiceSources;
import com.crosswalkdata.helix.pipelines.ServerRunScans;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.Map;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.arrow.memory.BufferAllocator;

/**
 * Scans as runs of this server (CWDI-513). When Studio Pipelines offers {@link ServerRunScans}, each scan is a short
 * run of the server: made as the querying user, with their rules for runs on workers, at the version the service
 * pins, on the workers that take this server's runs (the bundled Tray worker on a default server), listed and audited
 * there. No Tray URL or token is needed here. Without that service (an older server or Studio Pipelines, or runs on
 * workers switched off), each scan goes to the fallback: Tray directly, when {@code tray.url} is set.
 *
 * <p>The rows are read with the same checks as Tray's ({@link TrayServiceSources#read}): the declared schema, the
 * end, the row count, cancel. The service is looked up for every scan, so it can come and go with the plugins.
 *
 * <p>This is the only class that links helix-plugin-core's {@code ServerRunScans}: on a server whose copy is older,
 * only this class fails to load, and {@link DataServicesRuntime} keeps the fallback alone.
 */
final class ServerRunSources implements ServiceSources {

  private static final Logger LOG = Logger.getLogger(ServerRunSources.class.getName());
  private static final ObjectMapper JSON = new ObjectMapper();

  private final Supplier<ServerRunScans> lookup;
  private final ServiceSources fallback;
  private final long maxRows;
  private final long maxBytes;
  private final int maxSeconds;
  private final Duration startTimeout;
  private volatile Boolean usedLast;

  ServerRunSources(Supplier<ServerRunScans> lookup, ServiceSources fallback, long maxRows, long maxBytes,
                   int maxSeconds, Duration startTimeout) {
    this.lookup = lookup;
    this.fallback = fallback;
    this.maxRows = maxRows;
    this.maxBytes = maxBytes;
    this.maxSeconds = maxSeconds;
    this.startTimeout = startTimeout;
  }

  /** The server's service, when it has one this plugin can use. */
  static ServerRunScans offered() {
    try {
      ServerRunScans s = PlatformAccess.get(ServerRunScans.class, null);
      return s != null && s.version() == ServerRunScans.VERSION ? s : null;
    } catch (RuntimeException | LinkageError e) {
      return null;
    }
  }

  @Override
  public ServiceScan open(ServiceCatalog.Entry service, ScanRequest request, BufferAllocator allocator)
      throws IOException {
    return open(service, request, allocator, null);
  }

  @Override
  public ServiceScan open(ServiceCatalog.Entry service, ScanRequest request, BufferAllocator allocator, String user)
      throws IOException {
    ServerRunScans runs = user == null ? null : lookup.get();
    note(runs != null);
    if (runs == null) {
      return fallback.open(service, request, allocator, user);
    }
    ServiceDefinition d = service.definition();
    WorkerPushDown.Plan plan = WorkerPushDown.plan(d, request);
    Map<String, Object> scanBody = new java.util.LinkedHashMap<>(TrayServiceSources.scan(d, request, plan, user));
    // CWDI-517: at the row limit, the rows read up to there with a warning instead of HDS-ROW-LIMIT. Tray takes this
    // for runs of the server only, so it goes here and not into scans sent to Tray directly.
    if (d.cutsAtRowLimit()) scanBody.put("cutAtRowLimit", true);
    String scanJson = JSON.writeValueAsString(scanBody);
    ServerRunScans.Request q;
    try {
      q = new ServerRunScans.Request(user, d.qualifiedName(), d.project(), d.pipeline().path(),
          d.pipeline().version(), d.step(), plan.parameterValues(), scanJson, maxRows, maxBytes, maxSeconds);
    } catch (IllegalArgumentException e) {
      throw new IOException("HDS-SCAN-FAILED: the scan of " + d.qualifiedName() + " can't be a run of the server: "
          + e.getMessage());
    }
    return TrayServiceSources.read(d.qualifiedName(), ArrowTypes.sourceSchema(d, request.columns()),
        new RunFeed(runs, q), allocator, startTimeout);
  }

  /** Says once in the log which way scans go, and again when that changes. */
  private void note(boolean serverRuns) {
    Boolean before = usedLast;
    usedLast = serverRuns;
    if (before == null || before != serverRuns) {
      LOG.log(Level.INFO, serverRuns ? "Data services: scans are runs of this server (Studio Pipelines)"
          : "Data services: this server offers no scans as server runs; scans go to tray.url");
    }
  }

  /** One scan as a run of the server: started on the first read, so opening it never waits. */
  static final class RunFeed implements TrayServiceSources.Feed {
    private final ServerRunScans runs;
    private final ServerRunScans.Request request;
    private volatile ServerRunScans.Scan scan;
    private volatile boolean stopped;

    RunFeed(ServerRunScans runs, ServerRunScans.Request request) {
      this.runs = runs;
      this.request = request;
    }

    @Override
    public InputStream open(Duration startTimeout) throws IOException {
      ServerRunScans.Scan s;
      try {
        s = runs.open(request);
      } catch (ServerRunScans.ScanException e) {
        throw failed(e);
      }
      scan = s;
      if (stopped) {
        s.close();
        throw new TrayServiceSources.Failed("was cancelled");
      }
      try {
        return s.stream();
      } catch (ServerRunScans.ScanException e) {
        throw failed(e);
      }
    }

    @Override
    public TrayServiceSources.End end(InputStream in) throws IOException {
      try {
        ServerRunScans.Outcome o = scan.finish();
        return new TrayServiceSources.End(o.rows(), o.pushDown(), cut(o));
      } catch (ServerRunScans.ScanException e) {
        throw failed(e);
      }
    }

    @Override
    public void cancel() {
      stopped = true;
      ServerRunScans.Scan s = scan;
      if (s != null) s.close(); // stops it when it hasn't ended; else only lets go
    }

    /**
     * Whether the scan was cut at its row limit. A server whose helix-plugin-core predates CWDI-517 has no such
     * answer; its provider never cuts a scan (it fails at the limit), so false is right there.
     */
    static boolean cut(ServerRunScans.Outcome o) {
      try {
        return o.cut();
      } catch (LinkageError e) {
        return false;
      }
    }

    /**
     * The service's refusal as the kind the engine answers with its own code (CWDI-620): no free worker slot is
     * HDS-BUSY, a scan the user may not run is HDS-PERMISSION, the rest HDS-SCAN-FAILED.
     */
    static TrayServiceSources.Failed failed(ServerRunScans.ScanException e) {
      return switch (e.reason()) {
        case NO_WORKER -> new TrayServiceSources.Busy(words(e));
        case NOT_ALLOWED -> new TrayServiceSources.Refused(words(e));
        case LIMIT -> new TrayServiceSources.LimitReached(words(e));
        default -> new TrayServiceSources.Failed(words(e));
      };
    }

    /** The service's reason, as words that follow "the scan of SERVICE". */
    static String words(ServerRunScans.ScanException e) {
      String why = switch (e.reason()) {
        case NOT_ALLOWED -> "was refused as a run of the server";
        case NOT_FOUND -> "found no such pipeline version or step";
        case NO_WORKER -> "found no free worker slot";
        case LIMIT -> "reached a limit";
        case UNAVAILABLE -> "can't run on workers now";
        case FAILED -> "failed";
      };
      return why + (e.getMessage() == null ? "" : ": " + e.getMessage());
    }
  }
}
