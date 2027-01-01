package com.crosswalkdata.helix.dataservices.tray;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.catalog.SqlType;
import com.crosswalkdata.helix.dataservices.engine.ArrowTypes;
import com.crosswalkdata.helix.dataservices.engine.ServiceScan;
import com.crosswalkdata.helix.dataservices.engine.ServiceSources;
import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;
import com.crosswalkdata.helix.dataservices.pushdown.WorkerPushDown;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * Service scans on Tray workers (CWDI-492, design 5.3 and 6.5). Each scan is one call to Tray's rows transport
 * ({@code POST /api/v1/rows}) with a {@code scan} object and {@code format: arrow}. Tray places it on a worker as it
 * places a job (a slot, fair sharing, interactive priority) and relays the worker's Arrow stream, then an end line.
 *
 * <p>What the scan asks the worker for comes from {@link WorkerPushDown#plan}: the source step's columns, filters and
 * limit, applied there only when the pipeline is the version the service pins; and the pipeline parameters that
 * column filters set. The engine applies the whole query to what comes back, so push-down only saves work.
 *
 * <p>A scan ends normally only with Tray's end line and no error in it. A stream that breaks off, an end line with an
 * error (a limit reached, the pipeline failed, the worker lost), or a schema other than the declared one fails the
 * query with HDS-SCAN-FAILED; the engine never sees a short result as a whole one. Cancel closes the call, and Tray
 * stops the pipeline on the worker.
 */
public final class TrayServiceSources implements ServiceSources {

  /**
   * Where Tray is and what a scan may take.
   *
   * @param tray         Tray's base URL, for example {@code https://tray.example:8443}
   * @param token        a Tray token that may submit, and act for others ({@code tray.fairness.submit-on-behalf}) so
   *                     scans count for the querying user
   * @param sourceType   how Tray finds the pipelines: {@code repository} (the server's) or {@code file}
   * @param repository   the repository name, or null for the worker's own
   * @param maxRows      the most rows one scan may return; more is an error (at most Tray's tray.rows.max-rows)
   * @param maxBytes     the most bytes one scan may return; more is an error
   * @param maxSeconds   the most time one scan may take; longer is an error
   * @param startTimeout how long to wait for Tray to start answering (a worker slot, loading the pipeline)
   */
  public record Settings(URI tray, Supplier<String> token, String sourceType, String repository, long maxRows,
                         long maxBytes, int maxSeconds, Duration startTimeout) {
    public Settings {
      Objects.requireNonNull(tray, "tray");
      Objects.requireNonNull(token, "token");
      if (!"repository".equals(sourceType) && !"file".equals(sourceType)) {
        throw new IllegalArgumentException("sourceType must be repository or file");
      }
    }
  }

  static final String ARROW_STREAM = "application/vnd.apache.arrow.stream";
  static final int MAX_END_LINE = 64 * 1024;
  private static final ObjectMapper JSON = new ObjectMapper();

  private final Settings settings;
  private final HttpClient http;

  public TrayServiceSources(Settings settings, HttpClient http) {
    this.settings = settings;
    this.http = http;
  }

  @Override
  public ServiceScan open(ServiceCatalog.Entry service, ScanRequest request, BufferAllocator allocator)
      throws IOException {
    return open(service, request, allocator, null);
  }

  @Override
  public ServiceScan open(ServiceCatalog.Entry service, ScanRequest request, BufferAllocator allocator, String user)
      throws IOException {
    ServiceDefinition d = service.definition();
    WorkerPushDown.Plan plan = WorkerPushDown.plan(d, request);
    byte[] body = JSON.writeValueAsBytes(body(d, request, plan, user));
    HttpRequest call = HttpRequest.newBuilder(settings.tray().resolve("/api/v1/rows"))
        .header("Authorization", "Bearer " + settings.token().get())
        .header("Content-Type", "application/json")
        .header("Accept", ARROW_STREAM + ", application/json")
        .POST(HttpRequest.BodyPublishers.ofByteArray(body))
        .build();
    // Asynchronous: the engine registers every scan before it starts, and cancel must work while Tray finds a slot.
    CompletableFuture<HttpResponse<InputStream>> answer = http.sendAsync(call, HttpResponse.BodyHandlers.ofInputStream());
    Schema expected = ArrowTypes.sourceSchema(d, request.columns());
    return new TrayScan(d.qualifiedName(), expected, new TrayFeed(answer), allocator, settings.startTimeout());
  }

  /**
   * A scan read from another feed of Arrow batches (CWDI-513: a scan that is a run of the server), with the same
   * checks: the declared schema, the end, the row count, cancel.
   */
  public static ServiceScan read(String service, Schema expected, Feed feed, BufferAllocator allocator,
                                 Duration startTimeout) {
    return new TrayScan(service, expected, feed, allocator, startTimeout);
  }

  /** Where a scan's Arrow stream comes from, and how it ended. */
  public interface Feed {
    /**
     * The Arrow stream, read without reading ahead past its end-of-stream marker.
     *
     * @throws Failed why the scan didn't start, as words that follow "the scan of SERVICE"
     */
    InputStream open(Duration startTimeout) throws IOException;

    /**
     * After the end-of-stream marker: how the scan ended.
     *
     * @return what the worker did with the push-down, or null
     * @throws Failed when the scan isn't whole: a limit, a failure, no end
     */
    End end(InputStream in) throws IOException;

    /** Stops the scan, from any thread. */
    void cancel();
  }

  /**
   * How a scan ended: the rows its source says it sent, what it did with the push-down, and whether it stopped at its
   * row limit with the rows read up to there (CWDI-517; only when the scan asked for that).
   */
  public record End(long rows, String pushDown, boolean cut) {
    public End(long rows, String pushDown) {
      this(rows, pushDown, false);
    }
  }

  /** Why a scan failed, as words that follow "the scan of SERVICE". */
  public static class Failed extends IOException {
    public Failed(String why) {
      super(why);
    }
  }

  /**
   * The scan reached a row, byte or time limit (CWDI-499): the result would be cut, so the query fails with
   * HDS-ROW-LIMIT, never a short result.
   */
  public static final class LimitReached extends Failed {
    public LimitReached(String why) {
      super(why);
    }
  }

  /**
   * No worker could take the scan now (CWDI-620): the query fails with HDS-BUSY, as when admission control holds it,
   * so the client can try again.
   */
  public static final class Busy extends Failed {
    public Busy(String why) {
      super(why);
    }
  }

  /**
   * The scan was refused for the querying user, such as a user without Execute whose scan would be a run of the
   * server (CWDI-620): the query fails with HDS-PERMISSION.
   */
  public static final class Refused extends Failed {
    public Refused(String why) {
      super(why);
    }
  }

  /** Tray's rows call. */
  static final class TrayFeed implements Feed {
    private final CompletableFuture<HttpResponse<InputStream>> answer;
    private volatile InputStream body;

    TrayFeed(CompletableFuture<HttpResponse<InputStream>> answer) {
      this.answer = answer;
    }

    @Override
    public InputStream open(Duration startTimeout) throws IOException {
      HttpResponse<InputStream> r;
      try {
        r = answer.get(startTimeout.toMillis(), TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new Failed("was interrupted");
      } catch (TimeoutException e) {
        answer.cancel(true);
        throw new Failed("did not start within " + startTimeout.toSeconds() + " s");
      } catch (ExecutionException | java.util.concurrent.CancellationException e) {
        throw new Failed("could not reach Tray: " + e.getCause());
      }
      body = r.body();
      if (r.statusCode() != 200) {
        String why = refusal(r);
        cancel();
        throw r.statusCode() == 503 ? new Busy(why) : new Failed(why);
      }
      if (!r.headers().firstValue("Content-Type").orElse("").startsWith(ARROW_STREAM)) {
        cancel();
        throw new Failed("got an answer from Tray that isn't Arrow; is Tray older than CWDI-492?");
      }
      return new BufferedInputStream(body, 64 * 1024);
    }

    @Override
    public End end(InputStream in) throws IOException {
      JsonNode end;
      try {
        end = JSON.readTree(line(in));
      } catch (IOException | RuntimeException e) {
        end = null;
      }
      if (end == null || !end.path("end").asBoolean(false)) {
        throw new Failed("ended without Tray's end line");
      }
      if (end.hasNonNull("error")) {
        if (end.hasNonNull("stoppedBy")) {
          throw new LimitReached("reached its " + end.path("stoppedBy").asText() + " limit on Tray: "
              + end.path("error").asText());
        }
        throw new Failed("failed on Tray: " + end.path("error").asText());
      }
      return new End(end.path("rows").asLong(-1), end.path("pushDown").isTextual() ? end.path("pushDown").asText() : null);
    }

    @Override
    public void cancel() {
      answer.cancel(true);
      InputStream b = body;
      if (b != null) {
        try {
          b.close(); // aborts the call: Tray sees the caller go and the worker stops the pipeline
        } catch (IOException ignored) {
          // already gone
        }
      }
    }
  }

  /** The body of the rows call. */
  Map<String, Object> body(ServiceDefinition d, ScanRequest request, WorkerPushDown.Plan plan, String user) {
    Map<String, Object> source = new LinkedHashMap<>();
    source.put("type", settings.sourceType());
    source.put("path", d.pipeline().path());
    if (settings.repository() != null) source.put("repository", settings.repository());
    Map<String, Object> b = new LinkedHashMap<>();
    b.put("source", source);
    b.put("step", d.step());
    b.put("parameters", plan.parameterValues());
    b.put("maxRows", settings.maxRows());
    b.put("maxBytes", settings.maxBytes());
    b.put("maxSeconds", settings.maxSeconds());
    b.put("format", "arrow");
    b.put("scan", scan(d, request, plan, user));
    return b;
  }

  /**
   * The {@code scan} object of a rows call: the service, its project and pinned version, who it is for, the columns
   * and the worker's push-down.
   */
  public static Map<String, Object> scan(ServiceDefinition d, ScanRequest request, WorkerPushDown.Plan plan,
                                         String user) {
    Map<String, Object> scan = new LinkedHashMap<>();
    scan.put("service", d.qualifiedName());
    scan.put("project", d.project());
    scan.put("version", d.pipeline().version());
    if (user != null) scan.put("owner", user);
    List<Map<String, Object>> columns = new ArrayList<>();
    for (String name : request.columns()) {
      ServiceDefinition.Column c = d.columns().stream().filter(x -> x.name().equals(name)).findFirst()
          .orElseThrow(() -> new IllegalArgumentException("the service has no column " + name));
      Map<String, Object> col = new LinkedHashMap<>();
      col.put("name", c.name());
      col.put("type", c.type().name().name());
      SqlType t = c.type();
      Integer precision = t.name() == SqlType.Name.VARCHAR ? t.length() : t.precision();
      if (precision != null) col.put("precision", precision);
      if (t.scale() != null) col.put("scale", t.scale());
      col.put("nullable", c.nullable());
      columns.add(col);
    }
    scan.put("columns", columns);
    scan.put("pushDown", plan.read() == null ? null : pushDown(plan.read()));
    // The scan's own limit caps the service step's rows before the engine filters them: right only with no filter.
    // With filters, a limit goes only inside the push-down, which the worker applies with them or not at all.
    scan.put("limit", request.filters().isEmpty() ? request.limit() : null);
    return scan;
  }

  /** The worker's part of the plan, as JSON: AND and OR hold their terms in {@code terms}. */
  static Map<String, Object> pushDown(WorkerPushDown.SourceRead read) {
    Map<String, Object> p = new LinkedHashMap<>();
    p.put("step", read.step());
    p.put("kind", read.kind().name());
    p.put("columns", read.columns());
    List<Object> filters = new ArrayList<>();
    for (ScanRequest.PushedFilter f : read.filters()) filters.add(filter(f));
    p.put("filters", filters);
    p.put("limit", read.limit());
    if (read.stopAfter() != null) p.put("stopAfter", read.stopAfter()); // a worker without CWDI-511 ignores it
    Map<String, String> types = new LinkedHashMap<>();
    if (read.fieldTypes() != null) read.fieldTypes().forEach((k, v) -> types.put(k, v.name().name()));
    p.put("fieldTypes", types);
    return p;
  }

  private static Map<String, Object> filter(ScanRequest.PushedFilter f) {
    Map<String, Object> m = new LinkedHashMap<>();
    if (f.op() == ScanRequest.Op.AND || f.op() == ScanRequest.Op.OR) {
      m.put("op", f.op().name());
      List<Object> terms = new ArrayList<>();
      for (ScanRequest.PushedFilter t : f.terms()) terms.add(filter(t));
      m.put("terms", terms);
      return m;
    }
    m.put("column", f.column());
    m.put("op", f.op().name());
    List<Object> values = new ArrayList<>();
    for (Object v : f.values()) {
      if (v instanceof ScanRequest.Param) {
        throw new IllegalStateException("a parameter of the query was not bound before the scan");
      }
      values.add(v instanceof Double x ? BigDecimal.valueOf(x) : v);
    }
    m.put("values", values);
    return m;
  }

  /** One scan: the reader waits for Tray's answer on its first batch. */
  static final class TrayScan implements ServiceScan {
    private final String service;
    private final Feed feed;
    private final Duration startTimeout;
    private final Stats stats = new Stats();
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final Reader reader;

    TrayScan(String service, Schema expected, Feed feed, BufferAllocator allocator, Duration startTimeout) {
      this.service = service;
      this.feed = feed;
      this.startTimeout = startTimeout == null ? Duration.ofMinutes(2) : startTimeout;
      this.reader = new Reader(allocator, expected);
    }

    @Override
    public ArrowReader reader() {
      return reader;
    }

    @Override
    public void cancel() {
      if (cancelled.compareAndSet(false, true)) {
        stats.cancelledAtNanos = System.nanoTime();
        feed.cancel();
      }
    }

    @Override
    public Stats stats() {
      return stats;
    }

    @Override
    public void close() {
      if (!stats.finished) cancel();
      try {
        reader.close();
      } catch (IOException ignored) {
        // closing; nothing to report
      }
      feed.cancel();
    }

    private IOException failed(String why) {
      if (stats.stoppedAtNanos == 0) stats.stoppedAtNanos = System.nanoTime();
      return new IOException("HDS-SCAN-FAILED: the scan of " + service + " " + why);
    }

    private IOException failed(Failed e) {
      if (e instanceof Busy || e instanceof Refused) {
        if (stats.stoppedAtNanos == 0) stats.stoppedAtNanos = System.nanoTime();
        return new IOException((e instanceof Busy ? "HDS-BUSY" : "HDS-PERMISSION") + ": the scan of " + service + " "
            + e.getMessage());
      }
      if (!(e instanceof LimitReached)) return failed(e.getMessage());
      if (stats.stoppedAtNanos == 0) stats.stoppedAtNanos = System.nanoTime();
      return new IOException("HDS-ROW-LIMIT: the scan of " + service + " " + e.getMessage()
          + ". The result would be cut, so the query fails. Add a filter or a LIMIT, or ask an admin to raise "
          + "scan.maxRows, scan.maxBytes or scan.maxSeconds (and Tray's tray.scans.* limits)");
    }

    final class Reader extends ArrowReader {
      private final Schema expected;
      private InputStream in;
      private ArrowStreamReader stream;

      Reader(BufferAllocator allocator, Schema expected) {
        super(allocator);
        this.expected = expected;
      }

      @Override
      protected Schema readSchema() {
        return expected;
      }

      /**
       * The first failure, given again to every later call. DuckDB may ask a failed stream for its next batch again
       * (from another of its threads); it must get the same reason, not a new one made from a half-read answer.
       */
      private IOException failure;

      @Override
      public synchronized boolean loadNextBatch() throws IOException {
        if (failure != null) throw failure;
        try {
          return next();
        } catch (IOException e) {
          failure = e;
          throw e;
        }
      }

      private boolean next() throws IOException {
        if (cancelled.get()) throw failed("was cancelled");
        if (stats.finished) return false;
        if (stream == null) start();
        boolean more;
        try {
          more = stream.loadNextBatch();
        } catch (IOException | RuntimeException e) {
          throw cancelled.get() ? failed("was cancelled") : failed("broke off: Tray's answer ended early");
        }
        if (!more) {
          end();
          return false;
        }
        VectorSchemaRoot from = stream.getVectorSchemaRoot();
        VectorSchemaRoot to = getVectorSchemaRoot();
        try (ArrowRecordBatch batch = new VectorUnloader(from).getRecordBatch()) {
          new VectorLoader(to).load(batch);
        }
        stats.rowsRead.addAndGet(to.getRowCount());
        stats.rowsReturned.addAndGet(to.getRowCount());
        stats.batches.incrementAndGet();
        return true;
      }

      private void start() throws IOException {
        try {
          in = feed.open(startTimeout);
        } catch (Failed e) {
          throw cancelled.get() ? failed("was cancelled") : failed(e);
        }
        if (cancelled.get()) {
          feed.cancel();
          throw failed("was cancelled");
        }
        stream = new ArrowStreamReader(in, allocator);
        Schema got;
        try {
          got = stream.getVectorSchemaRoot().getSchema();
        } catch (IOException | RuntimeException e) {
          throw failed("broke off before its schema");
        }
        if (!same(expected, got)) {
          throw failed("got columns of other types than the service declares: " + got
              + "; the pipeline may have changed since the service was published");
        }
      }

      /** After the end-of-stream marker: Tray's end line says whether the scan is whole. */
      private void end() throws IOException {
        End end;
        try {
          end = feed.end(in);
        } catch (Failed e) {
          throw failed(e);
        } catch (IOException | RuntimeException e) {
          throw failed("ended without its end line");
        }
        if (end.rows() != stats.rowsReturned.get()) {
          throw failed("returned " + stats.rowsReturned.get() + " rows, but its source says it sent " + end.rows());
        }
        pushDown = end.pushDown();
        stats.pushDown = end.pushDown();
        stats.cut = end.cut();
        stats.finished = true;
      }

      volatile String pushDown;

      @Override
      public long bytesRead() {
        return stream == null ? 0 : stream.bytesRead();
      }

      @Override
      protected void closeReadSource() throws IOException {
        try {
          if (stream != null) stream.close();
        } finally {
          if (!stats.finished && stats.stoppedAtNanos == 0) stats.stoppedAtNanos = System.nanoTime();
          feed.cancel();
        }
      }
    }

    /** What the worker did with the push-down (applied, version_mismatch, ...), once the scan ended; else null. */
    public String pushDown() {
      return reader.pushDown;
    }
  }

  /** Tray's refusal, in its own words: its error code and message are Tray's, not the worker's. */
  static String refusal(HttpResponse<InputStream> r) {
    String code = "";
    String message = "";
    try (InputStream b = r.body()) {
      JsonNode n = JSON.readTree(b.readNBytes(16 * 1024));
      code = n.path("error").asText("");
      message = n.path("message").asText("");
    } catch (IOException | RuntimeException ignored) {
      // no JSON: the status says enough
    }
    String what = switch (r.statusCode()) {
      case 401, 403 -> "was refused by Tray (" + r.statusCode() + "): check the data services' Tray token and its "
          + "right to submit on behalf of others";
      case 404 -> "found no pipeline or step on the worker";
      case 503 -> "found no free worker slot";
      default -> "was refused by Tray (" + r.statusCode() + ")";
    };
    return what + (code.isEmpty() ? "" : " [" + code + "]") + (message.isEmpty() ? "" : ": " + message);
  }

  static boolean same(Schema expected, Schema got) {
    List<Field> a = expected.getFields();
    List<Field> b = got.getFields();
    if (a.size() != b.size()) return false;
    for (int i = 0; i < a.size(); i++) {
      if (!a.get(i).getName().equals(b.get(i).getName()) || !a.get(i).getType().equals(b.get(i).getType())) {
        return false;
      }
    }
    return true;
  }

  private static byte[] line(InputStream in) throws IOException {
    ByteArrayOutputStream b = new ByteArrayOutputStream();
    int c;
    while ((c = in.read()) != -1 && c != '\n') {
      if (b.size() >= MAX_END_LINE) throw new IOException("end line too long");
      b.write(c);
    }
    return b.toByteArray();
  }

}
