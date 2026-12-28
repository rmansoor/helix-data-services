package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.EngineException;
import com.crosswalkdata.helix.dataservices.engine.HistoryRedaction;
import com.crosswalkdata.helix.dataservices.engine.PlannedQuery;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import com.crosswalkdata.helix.dataservices.engine.RunningQuery;
import com.crosswalkdata.helix.dataservices.engine.ServiceDescriptions;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.math.BigDecimal;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;

/**
 * The REST query API (CWDI-496, design 6.4): SQL with typed positional parameters, the result as an Arrow stream,
 * NDJSON or CSV, services and their descriptions, EXPLAIN and cancel. The same engine, rules and audit as Flight SQL:
 * every query runs as the signed-in caller over the services they may see, the history and the audit line keep the
 * plan without values and the SQL only as a hash, and no row is ever logged.
 *
 * <p>Errors found before the first byte (SQL, parameters, admission, a scan that fails before the result starts)
 * are answered as problem details with a status. After that a result can still fail, and each format says so:
 * NDJSON ends with an error object instead of the end object; CSV and Arrow send the outcome in the
 * {@code Helix-Query-Status} trailer, and an Arrow stream then ends with an incomplete message, so no reader takes it
 * for a complete result. Every outcome is also in the query history.
 */
final class RestQueries {

  private static final Logger LOG = Logger.getLogger(RestQueries.class.getName());
  static final ObjectMapper JSON = new ObjectMapper();
  /** The trailer (and, for clients without trailers, the history) that tells how a CSV result ended. */
  static final String STATUS_TRAILER = "Helix-Query-Status";
  static final String QUERY_ID_HEADER = "Helix-Query-Id";

  /** The result formats, by media type. */
  enum Format {
    ARROW("application/vnd.apache.arrow.stream"),
    NDJSON("application/x-ndjson"),
    CSV("text/csv");

    final String mediaType;

    Format(String mediaType) {
      this.mediaType = mediaType;
    }

    /**
     * The format an Accept header asks for: the first of its media types we offer, in the client's order (quality
     * values are not weighed); NDJSON for none, {@code *}{@code /*} or {@code application/*}. Empty when it names only
     * types we don't offer.
     */
    static Optional<Format> of(String accept) {
      if (accept == null || accept.isBlank()) return Optional.of(NDJSON);
      for (String part : accept.split(",")) {
        String type = part.split(";")[0].trim().toLowerCase(Locale.ROOT);
        for (Format f : values()) if (f.mediaType.equals(type)) return Optional.of(f);
        if (type.equals("*/*") || type.equals("application/*")) return Optional.of(NDJSON);
        if (type.equals("text/*")) return Optional.of(CSV);
        if (type.equals("application/json")) return Optional.of(NDJSON);
      }
      return Optional.empty();
    }
  }

  /** A refusal of the request itself, before any query: a 400 with a Helix code. */
  static final class BadRequest extends RuntimeException {
    BadRequest(String message) {
      super(message);
    }
  }

  private static final java.util.Set<String> REQUEST_FIELDS = java.util.Set.of("sql", "parameters", "maxRows",
      "project");

  /** What the caller sends. */
  record Request(String sql, List<Object> parameters, long maxRows, String project) {}

  /** A query that planned, was admitted and whose result is ready to be read. */
  record Started(RunningQuery query, PlannedQuery plan, String user, Instant startedAt, long startedNanos,
                 ArrowReader result) {}

  private final QueryEngine engine;
  private final ServiceCatalog catalog;
  private final Function<String, QueryContext> contexts;
  private final BufferAllocator allocator;

  /**
   * @param contexts the caller's query context: which services they may see (the same as over Flight SQL)
   */
  RestQueries(QueryEngine engine, ServiceCatalog catalog, Function<String, QueryContext> contexts,
              BufferAllocator allocator) {
    this.engine = engine;
    this.catalog = catalog;
    this.contexts = contexts;
    this.allocator = allocator;
  }

  // ------------------------------------------------------------------ request

  /** The request body: {"sql": "...", "parameters": [{"type": "DATE", "value": "2026-01-01"}], "maxRows", "project"}. */
  static Request parse(byte[] body) {
    JsonNode n;
    try {
      n = JSON.readTree(body);
    } catch (IOException e) {
      throw new BadRequest("the request is not valid JSON");
    }
    if (n == null || !n.isObject()) throw new BadRequest("the request must be a JSON object");
    for (java.util.Iterator<String> it = n.fieldNames(); it.hasNext(); ) {
      String f = it.next();
      if (!REQUEST_FIELDS.contains(f)) {
        throw new BadRequest("unknown field " + f + "; a query takes sql, parameters, maxRows and project");
      }
    }
    String sql = n.path("sql").asText("");
    if (sql.isBlank()) throw new BadRequest("sql is required");
    List<Object> params = new ArrayList<>();
    JsonNode ps = n.path("parameters");
    if (!ps.isMissingNode() && !ps.isNull()) {
      if (!ps.isArray()) throw new BadRequest("parameters must be an array, one per ? in the SQL, in order");
      int i = 0;
      for (JsonNode p : ps) {
        i++;
        try {
          if (p.isObject()) {
            for (java.util.Iterator<String> it = p.fieldNames(); it.hasNext(); ) {
              String f = it.next();
              if (!f.equals("type") && !f.equals("value")) throw new IllegalArgumentException("unknown field " + f);
            }
            if (!p.has("value")) throw new IllegalArgumentException("value is required (null for NULL)");
          }
          params.add(p.isObject() ? value(p.path("type").asText(null), p.get("value")) : value(null, p));
        } catch (IllegalArgumentException e) {
          throw new BadRequest("parameter " + i + ": " + e.getMessage());
        }
      }
    }
    long maxRows = 0;
    JsonNode m = n.path("maxRows");
    if (!m.isMissingNode() && !m.isNull()) {
      if (!m.canConvertToLong() || m.asLong() < 0) throw new BadRequest("maxRows must be 0 (no limit) or more");
      maxRows = m.asLong();
    }
    String project = n.hasNonNull("project") ? n.get("project").asText().trim() : null;
    return new Request(sql, params, maxRows, project == null || project.isEmpty() ? null : project);
  }

  /**
   * A typed value, as the engine binds it. Without a type, JSON's own: string, integer (BIGINT), decimal number
   * (DECIMAL), boolean, null. Values never reach a log: a bad one is named by its position only.
   */
  static Object value(String type, JsonNode v) {
    if (v == null || v.isNull()) return null;
    if (type == null || type.isBlank()) {
      if (v.isTextual()) return v.asText();
      if (v.isBoolean()) return v.asBoolean();
      if (v.isIntegralNumber()) return v.canConvertToLong() ? (Object) v.asLong() : v.decimalValue();
      if (v.isNumber()) return v.decimalValue();
      throw new IllegalArgumentException("a value must be a string, number, boolean or null");
    }
    String t = type.trim().toUpperCase(Locale.ROOT);
    int paren = t.indexOf('(');
    if (paren > 0) t = t.substring(0, paren).trim();
    try {
      return switch (t) {
        case "VARCHAR", "CHAR", "STRING", "TEXT" -> v.asText();
        case "BIGINT" -> exactLong(v);
        case "INTEGER", "INT" -> Math.toIntExact(exactLong(v));
        case "SMALLINT" -> (short) Math.toIntExact(exactLong(v));
        case "DOUBLE", "FLOAT", "REAL" -> v.isNumber() ? v.asDouble() : Double.parseDouble(v.asText());
        case "DECIMAL", "NUMERIC" -> v.isNumber() ? v.decimalValue() : new BigDecimal(v.asText().trim());
        case "BOOLEAN" -> bool(v);
        case "DATE" -> LocalDate.parse(v.asText().trim());
        case "TIME" -> LocalTime.parse(v.asText().trim());
        case "TIMESTAMP" -> LocalDateTime.parse(v.asText().trim().replace(' ', 'T'));
        case "TIMESTAMPTZ", "TIMESTAMP_WITH_TIME_ZONE" -> OffsetDateTime.parse(v.asText().trim().replace(' ', 'T'));
        case "VARBINARY", "BLOB", "BINARY" -> Base64.getDecoder().decode(v.asText());
        default -> throw new IllegalArgumentException("the type " + type.trim() + " is not one of VARCHAR, BIGINT, "
            + "INTEGER, SMALLINT, DOUBLE, DECIMAL, BOOLEAN, DATE, TIME, TIMESTAMP, TIMESTAMPTZ, VARBINARY");
      };
    } catch (java.time.format.DateTimeParseException | NumberFormatException | ArithmeticException e) {
      throw new IllegalArgumentException("the value is not a valid " + t);
    }
  }

  private static long exactLong(JsonNode v) {
    if (v.isIntegralNumber() && v.canConvertToLong()) return v.asLong();
    if (v.isNumber()) return v.decimalValue().longValueExact();
    return Long.parseLong(v.asText().trim());
  }

  private static boolean bool(JsonNode v) {
    if (v.isBoolean()) return v.asBoolean();
    String s = v.asText().trim().toLowerCase(Locale.ROOT);
    if (s.equals("true")) return true;
    if (s.equals("false")) return false;
    throw new NumberFormatException("not a boolean");
  }

  /** The caller's context, with the request's project for unqualified names. */
  private QueryContext context(String user, String project) {
    QueryContext c = contexts.apply(user);
    return project == null ? c : new QueryContext(project, c.visible(), c.visibilityKey());
  }

  // ------------------------------------------------------------------ services

  /** The services the caller may query, each described as by {@link #service}. */
  List<Map<String, Object>> services(String user) {
    List<Map<String, Object>> out = new ArrayList<>();
    for (ServiceCatalog.Entry e : catalog.list(null, null, contexts.apply(user).visible())) {
      out.add(ServiceDescriptions.describe(e));
    }
    out.sort((a, b) -> (a.get("project") + "." + a.get("name")).compareToIgnoreCase(b.get("project") + "."
        + b.get("name")));
    return out;
  }

  /** One service the caller may query; empty also when it exists but they may not see it. */
  Optional<Map<String, Object>> service(String user, String project, String name) {
    return catalog.get(project, name).filter(contexts.apply(user).visible()).map(ServiceDescriptions::describe);
  }

  /** The plan, without running anything. Failures are in the history, like a query's. */
  String explain(String user, String sql, String project) {
    return plan(user, sql, project).explain();
  }

  private PlannedQuery plan(String user, String sql, String project) {
    try {
      return engine.prepare(sql, context(user, project));
    } catch (EngineException e) {
      record(new QueryHistory.Entry(0, user, Instant.now(), 0, 0, 0, e.code(), HistoryRedaction.message(
          e.getMessage()), null, 0, List.of(), 0, HistoryRedaction.sqlHash(sql)));
      throw e;
    }
  }

  // ------------------------------------------------------------------ queries

  /**
   * Plans, admits and starts a query as {@code user}, up to its first result: everything that can fail before the
   * response starts fails here, and is in the history.
   */
  Started start(String user, Request r) {
    PlannedQuery plan = plan(user, r.sql(), r.project());
    Instant startedAt = Instant.now();
    long started = System.nanoTime();
    RunningQuery rq;
    try {
      rq = engine.execute(plan, r.parameters(), allocator, null, r.maxRows(), user);
    } catch (EngineException e) {
      history(null, plan, user, startedAt, started, 0, 0, e.code(), e.getMessage());
      throw e;
    } catch (Exception e) {
      String m = firstLine(e);
      history(null, plan, user, startedAt, started, 0, 0, "HDS-EXECUTE", m);
      throw new EngineException("HDS-EXECUTE", m, e);
    }
    try {
      return new Started(rq, plan, user, startedAt, started, rq.result());
    } catch (Throwable e) {
      EngineException ee = rq.translate(e);
      rq.close();
      history(rq, plan, user, startedAt, started, 0, 0, ee.code(), ee.getMessage());
      throw ee;
    }
  }

  /**
   * How a result ended, for the trailer and the NDJSON last line. A result cut at a scan's row limit (CWDI-517) is
   * answered, with a warning: its code is {@code WARN-ROW-LIMIT} and its message says which scan stopped.
   */
  record Outcome(String code, String message, long rows, long millis) {
    boolean ok() {
      return code.equals("OK") || warned();
    }

    boolean warned() {
      return code.startsWith("WARN-");
    }
  }

  /**
   * Writes the result in {@code format} and closes the query; the outcome goes to the history in every case. When the
   * client goes away the query is cancelled.
   *
   * @return how it ended; throws only when the client went away
   */
  Outcome write(Started s, Format format, OutputStream out) throws IOException {
    long rows = 0;
    long bytes = 0;
    String code = "OK";
    String message = null;
    IOException breakOff = null;
    RunningQuery rq = s.query();
    JsonGenerator g = format == Format.NDJSON ? JSON.getFactory().createGenerator(out) : null;
    if (g != null) {
      g.setRootValueSeparator(null);
      g.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
    }
    try (rq) {
      VectorSchemaRoot root = s.result().getVectorSchemaRoot();
      switch (format) {
        case ARROW -> {
          ArrowStreamWriter w = new ArrowStreamWriter(root, null, Channels.newChannel(out));
          w.start();
          while (next(s, rq)) {
            w.writeBatch();
            rows += root.getRowCount();
            bytes += size(root);
          }
          w.end();
        }
        case NDJSON -> {
          Map<String, Object> head = new LinkedHashMap<>();
          head.put("queryId", rq.id);
          head.put("columns", columns(s.plan()));
          JSON.writeValue(g, head);
          g.writeRaw('\n');
          g.flush();
          while (next(s, rq)) {
            for (int i = 0; i < root.getRowCount(); i++) {
              g.writeStartArray();
              for (FieldVector v : root.getFieldVectors()) writeJson(g, v, i);
              g.writeEndArray();
              g.writeRaw('\n');
            }
            g.flush();
            rows += root.getRowCount();
            bytes += size(root);
          }
          g.flush();
        }
        case CSV -> {
          Writer w = new OutputStreamWriter(out, StandardCharsets.UTF_8);
          List<FieldVector> vs = root.getFieldVectors();
          for (int c = 0; c < vs.size(); c++) {
            if (c > 0) w.write(',');
            w.write(csv(vs.get(c).getName()));
          }
          w.write("\r\n");
          while (next(s, rq)) {
            for (int i = 0; i < root.getRowCount(); i++) {
              for (int c = 0; c < vs.size(); c++) {
                if (c > 0) w.write(',');
                String text = text(vs.get(c), i);
                if (text != null) w.write(csv(text));
              }
              w.write("\r\n");
            }
            w.flush();
            rows += root.getRowCount();
            bytes += size(root);
          }
          w.flush();
        }
        default -> throw new IllegalStateException(String.valueOf(format));
      }
      String cut = rq.cutWarning(); // the whole result was read, so every scan has said whether it was cut
      if (cut != null) {
        code = RunningQuery.CUT_OUTCOME;
        message = cut;
      }
    } catch (Throwable e) {
      EngineException ee = rq.translate(clientGone(e) ? new EngineException("HDS-CANCELLED",
          "the client went away") : e);
      rq.cancel();
      code = ee.code();
      message = detail(ee);
      if (clientGone(e)) {
        breakOff = e instanceof IOException io ? io : new IOException(ee.getMessage(), e);
      } else if (format == Format.ARROW) {
        // A stream that just stops reads as complete to most Arrow readers (EOF between messages counts as the
        // end), and the container ends the HTTP body cleanly. So end it with a message that can't be whole.
        try {
          out.write(INCOMPLETE);
          out.flush();
        } catch (IOException gone) {
          breakOff = gone;
        }
      }
    }
    long millis = (System.nanoTime() - s.startedNanos()) / 1_000_000;
    history(rq, s.plan(), s.user(), s.startedAt(), s.startedNanos(), rows, bytes, code, message);
    Outcome o = new Outcome(code, message, rows, millis);
    if (breakOff != null) throw breakOff;
    if (g != null) {
      Map<String, Object> last = new LinkedHashMap<>();
      if (o.ok()) {
        last.put("end", true);
        if (o.warned()) last.put("warning", Map.of("code", code, "message", String.valueOf(message)));
      } else {
        last.put("error", Map.of("code", code, "message", String.valueOf(message)));
      }
      last.put("queryId", rq.id);
      last.put("rows", rows);
      last.put("millis", millis);
      // through the generator, after anything it still holds: the last line is always last
      JSON.writeValue(g, last);
      g.writeRaw('\n');
      g.flush();
    }
    return o;
  }

  /** An engine error's message without its code in front (the code travels on its own). */
  static String detail(EngineException e) {
    String m = String.valueOf(e.getMessage());
    String prefix = e.code() + ": ";
    return m.startsWith(prefix) ? m.substring(prefix.length()) : m;
  }

  /**
   * Ends a failed Arrow result: the IPC continuation marker and a metadata length with no metadata after it, so every
   * reader reports a truncated stream instead of taking the rows so far for the whole result.
   */
  static final byte[] INCOMPLETE = {(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 0, 0, 1, 0};

  /**
   * The trailer value: {@code end; rows=8; queryId=3}, {@code end; warning=WARN-ROW-LIMIT; rows=8; queryId=3} for a
   * cut result, or {@code error; code=HDS-SCAN-FAILED; rows=2; queryId=3}.
   */
  static String status(Outcome o, long queryId) {
    return (o.warned() ? "end; warning=" + o.code() : o.ok() ? "end" : "error; code=" + o.code()) + "; rows="
        + o.rows() + "; queryId=" + queryId;
  }

  private static boolean next(Started s, RunningQuery rq) throws IOException {
    if (rq.cancelledAtNanos() != 0) throw new EngineException("HDS-CANCELLED", "the query was cancelled");
    return s.result().loadNextBatch();
  }

  /** A write that failed because the client closed the connection. */
  private static boolean clientGone(Throwable e) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      String n = t.getClass().getName();
      if (n.endsWith("ClientAbortException") || n.endsWith("EofException")
          || t instanceof java.nio.channels.ClosedChannelException) {
        return true;
      }
      if (t instanceof IOException && String.valueOf(t.getMessage()).toLowerCase(Locale.ROOT).contains("broken pipe")) {
        return true;
      }
    }
    return false;
  }

  private static long size(VectorSchemaRoot root) {
    long n = 0;
    for (FieldVector v : root.getFieldVectors()) n += v.getBufferSize();
    return n;
  }

  /** The result columns, with SQL types, for the NDJSON first line. */
  static List<Map<String, Object>> columns(PlannedQuery plan) {
    List<Map<String, Object>> out = new ArrayList<>();
    if (plan.explainOnly()) {
      out.add(Map.of("name", "PLAN", "type", "VARCHAR", "nullable", true));
      return out;
    }
    RelDataType t = plan.resultType();
    for (RelDataTypeField f : t.getFieldList()) {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("name", f.getName());
      m.put("type", sqlType(f.getType()));
      m.put("nullable", f.getType().isNullable());
      out.add(m);
    }
    return out;
  }

  static String sqlType(RelDataType t) {
    return switch (t.getSqlTypeName()) {
      case DECIMAL -> "DECIMAL(" + t.getPrecision() + "," + t.getScale() + ")";
      case CHAR, VARCHAR -> "VARCHAR";
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> "TIMESTAMPTZ";
      case BINARY, VARBINARY -> "VARBINARY";
      case FLOAT, DOUBLE -> "DOUBLE";
      default -> t.getSqlTypeName().getName();
    };
  }

  // ------------------------------------------------------------------ values

  /** A value as JSON: numbers as numbers (non-finite doubles as strings), times as ISO-8601 text, bytes as base64. */
  static void writeJson(JsonGenerator g, FieldVector v, int i) throws IOException {
    if (v.isNull(i)) {
      g.writeNull();
      return;
    }
    Object o = v.getObject(i);
    if (o instanceof Boolean b) {
      g.writeBoolean(b);
    } else if (o instanceof BigDecimal d) {
      g.writeNumber(d);
    } else if (o instanceof Double d) {
      if (d.isNaN() || d.isInfinite()) g.writeString(d.toString());
      else g.writeNumber(d);
    } else if (o instanceof Float f) {
      if (f.isNaN() || f.isInfinite()) g.writeString(f.toString());
      else g.writeNumber(f);
    } else if (o instanceof Long || o instanceof Integer || o instanceof Short || o instanceof Byte) {
      if (isTemporal(v)) g.writeString(text(v, i));
      else g.writeNumber(((Number) o).longValue());
    } else {
      g.writeString(text(v, i));
    }
  }

  private static boolean isTemporal(FieldVector v) {
    ArrowType t = v.getField().getType();
    return t instanceof ArrowType.Date || t instanceof ArrowType.Time || t instanceof ArrowType.Timestamp;
  }

  /** A value as text (CSV and JSON strings); null for NULL. */
  static String text(FieldVector v, int i) {
    if (v.isNull(i)) return null;
    if (v instanceof DateDayVector d) return LocalDate.ofEpochDay(d.get(i)).toString();
    if (v instanceof DateMilliVector d) return LocalDate.ofEpochDay(Math.floorDiv(d.get(i), 86_400_000L)).toString();
    if (v instanceof TimeMicroVector t) return LocalTime.ofNanoOfDay(t.get(i) * 1_000L).toString();
    if (v instanceof TimeStampVector ts) {
      ArrowType.Timestamp type = (ArrowType.Timestamp) v.getField().getType();
      long raw = ts.get(i);
      Instant at = switch (type.getUnit()) {
        case SECOND -> Instant.ofEpochSecond(raw);
        case MILLISECOND -> Instant.ofEpochMilli(raw);
        case MICROSECOND -> Instant.ofEpochSecond(Math.floorDiv(raw, 1_000_000L), Math.floorMod(raw, 1_000_000L) * 1_000L);
        case NANOSECOND -> Instant.ofEpochSecond(Math.floorDiv(raw, 1_000_000_000L), Math.floorMod(raw, 1_000_000_000L));
      };
      return type.getTimezone() == null ? LocalDateTime.ofInstant(at, java.time.ZoneOffset.UTC).toString()
          : at.toString();
    }
    Object o = v.getObject(i);
    if (o instanceof byte[] b) return Base64.getEncoder().encodeToString(b);
    if (o instanceof BigDecimal d) return d.toPlainString();
    return String.valueOf(o);
  }

  /** RFC 4180: quoted when it holds a comma, quote, CR or LF, with quotes doubled. */
  static String csv(String s) {
    if (s.indexOf(',') < 0 && s.indexOf('"') < 0 && s.indexOf('\n') < 0 && s.indexOf('\r') < 0) return s;
    return '"' + s.replace("\"", "\"\"") + '"';
  }

  // ------------------------------------------------------------------ cancel

  /**
   * Cancels a running query: the caller's own, or any for a manager. Empty when there is no such query or it is
   * someone else's (the caller can't tell which).
   */
  Optional<RunningQuery.Live> cancel(String user, long id, boolean manager) {
    Optional<RunningQuery.Live> q = engine.live().stream().filter(l -> l.id() == id).findFirst();
    if (q.isEmpty() || (!manager && (user == null || !user.equals(q.get().user())))) return Optional.empty();
    return engine.cancel(id);
  }

  // ------------------------------------------------------------------ history

  /** One history entry, as Flight SQL writes it: no values, the SQL only as a hash. Never fails the call. */
  private void history(RunningQuery rq, PlannedQuery plan, String user, Instant startedAt, long started, long rows,
                       long bytes, String outcome, String message) {
    record(new QueryHistory.Entry(rq == null ? 0 : rq.id, user, startedAt, rq == null ? 0 : rq.queueMillis(),
        (System.nanoTime() - started) / 1_000_000, rows, outcome, HistoryRedaction.message(message),
        plan.explainWithoutValues(), rq == null ? 0 : rq.maxSpillBytes(), rq == null ? List.of() : rq.historyScans(),
        bytes, HistoryRedaction.sqlHash(plan.sql())));
  }

  private void record(QueryHistory.Entry e) {
    try {
      engine.history().record(e);
    } catch (RuntimeException x) {
      LOG.log(Level.WARNING, "query history: " + x);
    }
  }

  static String firstLine(Throwable e) {
    String m = String.valueOf(e.getMessage());
    return m.lines().filter(l -> !l.isBlank()).findFirst().orElse(e.getClass().getSimpleName());
  }
}
