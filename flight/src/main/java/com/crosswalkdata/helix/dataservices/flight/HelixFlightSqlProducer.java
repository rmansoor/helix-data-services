package com.crosswalkdata.helix.dataservices.flight;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.engine.EngineException;
import com.crosswalkdata.helix.dataservices.engine.PlannedQuery;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import com.crosswalkdata.helix.dataservices.engine.QueryPlanner;
import com.crosswalkdata.helix.dataservices.engine.RunningQuery;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import java.lang.System.Logger.Level;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.ActionType;
import org.apache.arrow.flight.BackpressureStrategy;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.CancelFlightInfoRequest;
import org.apache.arrow.flight.CancelStatus;
import org.apache.arrow.flight.CloseSessionRequest;
import org.apache.arrow.flight.CloseSessionResult;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.PutResult;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.SchemaResult;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.FlightSqlProducer;
import org.apache.arrow.flight.sql.FlightSqlUtils;
import org.apache.arrow.flight.sql.NoOpFlightSqlProducer;
import org.apache.arrow.flight.sql.SqlInfoBuilder;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.NullVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * The Flight SQL endpoint (design 6.1): statements and prepared statements planned by the {@link QueryEngine},
 * metadata from the {@link ServiceCatalog} filtered by the caller's rights, cancel, and the Helix actions.
 *
 * <p>Every call runs as the caller {@link CallMiddleware} signed in. Statement and prepared-statement handles belong to
 * that user: another user's handle is "not found". Parameter values arrive as an Arrow batch and are bound as typed
 * values; they never become SQL text.
 *
 * <p>A result stream ends either with an error status carrying a Helix error code, or normally; the last batch then
 * carries a completion record as app metadata: {@code {"end":true,"queryId":…,"rows":…,"batches":…,"millis":…}}.
 */
public final class HelixFlightSqlProducer extends NoOpFlightSqlProducer implements AutoCloseable {
  private static final System.Logger LOG = System.getLogger("com.crosswalkdata.helix.dataservices.flight");
  private static final SecureRandom RANDOM = new SecureRandom();
  private static final ObjectMapper JSON = new ObjectMapper();

  /** Custom actions. */
  public static final String ACTION_EXPLAIN = "helix.explain";
  public static final String ACTION_ANNOTATIONS = "helix.service.annotations";
  public static final String ACTION_PING = "helix.ping";
  public static final String ACTION_SIGN_OUT = "helix.sign-out";
  static final String CLOSE_SESSION = "CloseSession";

  /**
   * Endpoint limits.
   *
   * @param statementTtl        an executed-but-never-fetched statement is dropped after this
   * @param preparedIdleTtl     a prepared statement unused for this long is closed
   * @param maxPreparedPerUser  open prepared statements one user may hold
   * @param idleStream          a query whose client reads none of its rows for this long is stopped with HDS-TIMEOUT
   *                            and frees its slot (CWDI-499); zero for no limit
   */
  public record Limits(Duration statementTtl, Duration preparedIdleTtl, int maxPreparedPerUser, Duration idleStream) {
    public static Limits defaults() {
      return new Limits(Duration.ofMinutes(10), Duration.ofHours(1), 1_000, Duration.ofMinutes(5));
    }

    public Limits withIdleStream(Duration idle) {
      return new Limits(statementTtl, preparedIdleTtl, maxPreparedPerUser, idle);
    }
  }

  private record Statement(String owner, PlannedQuery plan, Instant created) {}

  private static final class Prepared {
    final String owner;
    final PlannedQuery plan;
    volatile List<Object> params = List.of();
    volatile Instant lastUsed = Instant.now();

    Prepared(String owner, PlannedQuery plan) {
      this.owner = owner;
      this.plan = plan;
    }
  }

  private record Active(String owner, RunningQuery query) {}

  private final QueryEngine engine;
  private final ServiceCatalog catalog;
  private final SessionTokens sessions;
  private final BufferAllocator allocator;
  private final Limits limits;
  private final SqlInfoBuilder sqlInfo;
  private final Map<ByteString, Statement> statements = new ConcurrentHashMap<>();
  private final Map<ByteString, Prepared> prepared = new ConcurrentHashMap<>();
  private final Map<ByteString, Set<Active>> running = new ConcurrentHashMap<>();
  private final ScheduledExecutorService sweeper = Executors.newSingleThreadScheduledExecutor(r -> {
    Thread t = new Thread(r, "hds-flight-sweeper");
    t.setDaemon(true);
    return t;
  });

  /** Counters for tests and the admin page. */
  public final AtomicLong executions = new AtomicLong();
  public final AtomicLong preparedCreated = new AtomicLong();

  public HelixFlightSqlProducer(QueryEngine engine, ServiceCatalog catalog, SessionTokens sessions,
                                BufferAllocator allocator, Limits limits, String version) {
    this.engine = engine;
    this.catalog = catalog;
    this.sessions = sessions;
    this.allocator = allocator;
    this.limits = limits;
    this.sqlInfo = new SqlInfoBuilder()
        .withFlightSqlServerName("Helix Data Services")
        .withFlightSqlServerVersion(version)
        .withFlightSqlServerArrowVersion("20.0.0")
        .withFlightSqlServerReadOnly(true)
        .withFlightSqlServerSql(true)
        .withFlightSqlServerSubstrait(false)
        .withFlightSqlServerTransaction(FlightSql.SqlSupportedTransaction.SQL_SUPPORTED_TRANSACTION_NONE)
        .withFlightSqlServerCancel(true)
        .withFlightSqlServerStatementTimeout((int) Math.min(Integer.MAX_VALUE,
            engine.settings().defaultTimeout().toSeconds()))
        .withSqlIdentifierQuoteChar("\"")
        .withSqlSearchStringEscape("\\")
        .withSqlExtraNameCharacters("")
        .withSqlSchemaTerm("project")
        .withSqlCatalogTerm("catalog")
        .withSqlProcedureTerm("procedure")
        .withSqlDdlCatalog(false)
        .withSqlDdlSchema(false)
        .withSqlDdlTable(false)
        .withSqlNullPlusNullIsNull(true)
        .withSqlCatalogAtStart(true)
        .withSqlSelectForUpdateSupported(false)
        .withSqlStoredProceduresSupported(false)
        .withSqlTransactionsSupported(false)
        .withSqlBatchUpdatesSupported(false)
        .withSqlSavepointsSupported(false)
        .withSqlNamedParametersSupported(false)
        .withSqlLocatorsUpdateCopy(false)
        .withSqlStoredFunctionsUsingCallSyntaxSupported(false)
        .withSqlCorrelatedSubqueriesSupported(true)
        .withSqlIdentifierCase(FlightSql.SqlSupportedCaseSensitivity.SQL_CASE_SENSITIVITY_CASE_INSENSITIVE)
        .withSqlQuotedIdentifierCase(FlightSql.SqlSupportedCaseSensitivity.SQL_CASE_SENSITIVITY_CASE_INSENSITIVE);
    sweeper.scheduleWithFixedDelay(this::sweep, 1, 1, TimeUnit.MINUTES);
  }

  // ------------------------------------------------------------------ callers and handles

  private static CallMiddleware call(CallContext ctx) {
    CallMiddleware m = ctx.getMiddleware(CallMiddleware.KEY);
    if (m == null) throw FlightErrors.error(CallStatus.UNAUTHENTICATED, "HDS-SIGNIN", "not signed in");
    return m;
  }

  private static ByteString newHandle() {
    byte[] b = new byte[18];
    RANDOM.nextBytes(b);
    return ByteString.copyFrom(b);
  }

  private static FlightRuntimeException unknownStatement() {
    return FlightErrors.error(CallStatus.NOT_FOUND, "HDS-STATEMENT", "unknown, closed or expired statement");
  }

  private PlannedQuery plan(String sql, Caller caller) {
    try {
      return engine.prepare(sql, caller.context());
    } catch (EngineException e) {
      // a query that never got a plan (unknown or hidden service, bad SQL) is still one query in the history and the
      // audit (CWDI-498), with its hash and code, never its text
      try {
        engine.history().record(new com.crosswalkdata.helix.dataservices.engine.QueryHistory.Entry(0, caller.user(),
            Instant.now(), 0, 0, 0, e.code(), com.crosswalkdata.helix.dataservices.engine.HistoryRedaction.message(
                e.getMessage()), null, 0, List.of(), 0,
            com.crosswalkdata.helix.dataservices.engine.HistoryRedaction.sqlHash(sql)));
      } catch (RuntimeException ignored) {
        // never fails the call
      }
      throw FlightErrors.from(e);
    }
  }

  private Prepared prepared(ByteString handle, Caller caller) {
    Prepared p = prepared.get(handle);
    if (p == null || !p.owner.equals(caller.user())) throw unknownStatement();
    p.lastUsed = Instant.now();
    return p;
  }

  private void sweep() {
    Instant now = Instant.now();
    statements.values().removeIf(s -> s.created.plus(limits.statementTtl).isBefore(now));
    prepared.values().removeIf(p -> p.lastUsed.plus(limits.preparedIdleTtl).isBefore(now));
  }

  static Schema schemaOf(PlannedQuery p) {
    return FlightMetadata.withColumnMetadata(p.resultSchema(), p.explainOnly() ? null : p.resultType(), null, null,
        null);
  }

  private static FlightInfo info(Message ticket, Schema schema, FlightDescriptor descriptor) {
    return new FlightInfo(schema, descriptor, List.of(new FlightEndpoint(new Ticket(Any.pack(ticket).toByteArray()))),
        -1, -1);
  }

  // ------------------------------------------------------------------ statements

  @Override
  public FlightInfo getFlightInfoStatement(FlightSql.CommandStatementQuery cmd, CallContext ctx,
                                           FlightDescriptor descriptor) {
    Caller caller = call(ctx).caller();
    PlannedQuery p = plan(cmd.getQuery(), caller);
    ByteString handle = newHandle();
    statements.put(handle, new Statement(caller.user(), p, Instant.now()));
    return info(FlightSql.TicketStatementQuery.newBuilder().setStatementHandle(handle).build(), schemaOf(p),
        descriptor);
  }

  @Override
  public SchemaResult getSchemaStatement(FlightSql.CommandStatementQuery cmd, CallContext ctx,
                                         FlightDescriptor descriptor) {
    return new SchemaResult(schemaOf(plan(cmd.getQuery(), call(ctx).caller())));
  }

  @Override
  public void getStreamStatement(FlightSql.TicketStatementQuery ticket, CallContext ctx, ServerStreamListener listener) {
    CallMiddleware m = call(ctx);
    Statement s = statements.remove(ticket.getStatementHandle());
    if (s == null || !s.owner.equals(m.caller().user())) {
      listener.error(unknownStatement());
      return;
    }
    run(ticket.getStatementHandle(), m, s.plan, List.of(), listener);
  }

  // ------------------------------------------------------------------ prepared statements

  @Override
  public void createPreparedStatement(FlightSql.ActionCreatePreparedStatementRequest req, CallContext ctx,
                                      StreamListener<Result> listener) {
    try {
      Caller caller = call(ctx).caller();
      long open = prepared.values().stream().filter(p -> p.owner.equals(caller.user())).count();
      if (open >= limits.maxPreparedPerUser) {
        throw FlightErrors.error(CallStatus.RESOURCE_EXHAUSTED, "HDS-BUSY", "too many open prepared statements ("
            + open + "); close some first");
      }
      PlannedQuery p = plan(req.getQuery(), caller);
      ByteString handle = newHandle();
      prepared.put(handle, new Prepared(caller.user(), p));
      preparedCreated.incrementAndGet();
      FlightSql.ActionCreatePreparedStatementResult result = FlightSql.ActionCreatePreparedStatementResult.newBuilder()
          .setPreparedStatementHandle(handle)
          .setDatasetSchema(ByteString.copyFrom(schemaOf(p).serializeAsMessage()))
          .setParameterSchema(ByteString.copyFrom(FlightMetadata.withColumnMetadata(
              com.crosswalkdata.helix.dataservices.engine.ArrowTypes.resultSchema(p.parameterType()),
              p.parameterType(), null, null, null).serializeAsMessage()))
          .build();
      listener.onNext(new Result(Any.pack(result).toByteArray()));
      listener.onCompleted();
    } catch (RuntimeException e) {
      listener.onError(e);
    }
  }

  @Override
  public void closePreparedStatement(FlightSql.ActionClosePreparedStatementRequest req, CallContext ctx,
                                     StreamListener<Result> listener) {
    Caller caller = call(ctx).caller();
    prepared.computeIfPresent(req.getPreparedStatementHandle(), (k, p) -> p.owner.equals(caller.user()) ? null : p);
    listener.onCompleted();
  }

  @Override
  public Runnable acceptPutPreparedStatementQuery(FlightSql.CommandPreparedStatementQuery cmd, CallContext ctx,
                                                  FlightStream stream, StreamListener<PutResult> ack) {
    Caller caller = call(ctx).caller();
    return () -> {
      try {
        Prepared p = prepared(cmd.getPreparedStatementHandle(), caller);
        List<Object> values = null;
        while (stream.next()) {
          VectorSchemaRoot root = stream.getRoot();
          if (root.getRowCount() == 0) continue;
          if (values != null || root.getRowCount() > 1) {
            throw FlightErrors.error(CallStatus.INVALID_ARGUMENT, "HDS-SQL-PARAMETERS",
                "send one row of parameter values per execution");
          }
          if (root.getFieldVectors().size() != p.plan.parameterCount()) {
            throw FlightErrors.error(CallStatus.INVALID_ARGUMENT, "HDS-SQL-PARAMETERS", "the statement has "
                + p.plan.parameterCount() + " parameters but " + root.getFieldVectors().size() + " values were sent");
          }
          values = new ArrayList<>();
          for (FieldVector v : root.getFieldVectors()) values.add(javaValue(v, 0));
        }
        p.params = values == null ? List.of() : java.util.Collections.unmodifiableList(values);
        ack.onCompleted();
      } catch (FlightRuntimeException e) {
        ack.onError(e);
      } catch (RuntimeException e) {
        ack.onError(FlightErrors.error(CallStatus.INVALID_ARGUMENT, "HDS-SQL-PARAMETERS",
            "the parameter values could not be read: " + firstLine(e)));
      }
    };
  }

  /** A typed Java value from an Arrow parameter vector. Unsupported Arrow types are refused, never stringified. */
  static Object javaValue(FieldVector v, int row) {
    if (v instanceof NullVector || v.isNull(row)) return null;
    return switch (v) {
      case VarCharVector s -> new String(s.get(row), StandardCharsets.UTF_8);
      case LargeVarCharVector s -> new String(s.get(row), StandardCharsets.UTF_8);
      case DateDayVector d -> LocalDate.ofEpochDay(d.get(row));
      case DateMilliVector d -> LocalDate.ofEpochDay(Math.floorDiv(d.get(row), 86_400_000L));
      case TimeSecVector t -> LocalTime.ofSecondOfDay(t.get(row));
      case TimeMilliVector t -> LocalTime.ofNanoOfDay(t.get(row) * 1_000_000L);
      case TimeMicroVector t -> LocalTime.ofNanoOfDay(t.get(row) * 1_000L);
      case TimeNanoVector t -> LocalTime.ofNanoOfDay(t.get(row));
      case TimeStampVector t -> timestamp(t, row);
      case VarBinaryVector b -> b.get(row);
      default -> {
        Object o = v.getObject(row);
        if (o instanceof Number || o instanceof Boolean) yield o;
        throw FlightErrors.error(CallStatus.INVALID_ARGUMENT, "HDS-SQL-PARAMETERS", "parameter values of Arrow type "
            + v.getField().getType() + " are not supported");
      }
    };
  }

  private static Object timestamp(TimeStampVector t, int row) {
    ArrowType.Timestamp type = (ArrowType.Timestamp) t.getField().getType();
    long v = t.get(row);
    Instant i = switch (type.getUnit()) {
      case SECOND -> Instant.ofEpochSecond(v);
      case MILLISECOND -> Instant.ofEpochMilli(v);
      case MICROSECOND -> Instant.ofEpochSecond(Math.floorDiv(v, 1_000_000L), Math.floorMod(v, 1_000_000L) * 1_000L);
      case NANOSECOND -> Instant.ofEpochSecond(Math.floorDiv(v, 1_000_000_000L), Math.floorMod(v, 1_000_000_000L));
    };
    return type.getTimezone() == null ? LocalDateTime.ofInstant(i, ZoneOffset.UTC) : OffsetDateTime.ofInstant(i,
        ZoneOffset.UTC);
  }

  @Override
  public FlightInfo getFlightInfoPreparedStatement(FlightSql.CommandPreparedStatementQuery cmd, CallContext ctx,
                                                   FlightDescriptor descriptor) {
    Prepared p = prepared(cmd.getPreparedStatementHandle(), call(ctx).caller());
    return info(cmd, schemaOf(p.plan), descriptor);
  }

  @Override
  public SchemaResult getSchemaPreparedStatement(FlightSql.CommandPreparedStatementQuery cmd, CallContext ctx,
                                                 FlightDescriptor descriptor) {
    return new SchemaResult(schemaOf(prepared(cmd.getPreparedStatementHandle(), call(ctx).caller()).plan));
  }

  @Override
  public void getStreamPreparedStatement(FlightSql.CommandPreparedStatementQuery cmd, CallContext ctx,
                                         ServerStreamListener listener) {
    CallMiddleware m = call(ctx);
    Prepared p;
    try {
      p = prepared(cmd.getPreparedStatementHandle(), m.caller());
    } catch (FlightRuntimeException e) {
      listener.error(e);
      return;
    }
    run(cmd.getPreparedStatementHandle(), m, p.plan, p.params, listener);
  }

  // ------------------------------------------------------------------ execution

  private void run(ByteString handle, CallMiddleware m, PlannedQuery plan, List<Object> params,
                   ServerStreamListener listener) {
    executions.incrementAndGet();
    long started = System.nanoTime();
    java.time.Instant startedAt = java.time.Instant.now();
    io.grpc.Deadline deadline = io.grpc.Context.current().getDeadline();
    Duration timeout = deadline == null ? null
        : Duration.ofMillis(Math.max(1, deadline.timeRemaining(TimeUnit.MILLISECONDS)));
    RunningQuery rq;
    try {
      rq = engine.execute(plan, params, allocator, timeout, m.maxRows(), m.caller().user());
    } catch (EngineException e) {
      history(null, plan, m.caller().user(), startedAt, started, 0, 0, e.code(), e.getMessage());
      listener.error(FlightErrors.from(e));
      return;
    } catch (Exception e) {
      history(null, plan, m.caller().user(), startedAt, started, 0, 0, "HDS-EXECUTE", firstLine(e));
      listener.error(FlightErrors.error(CallStatus.INTERNAL, "HDS-EXECUTE", firstLine(e)));
      return;
    }
    Active active = new Active(m.caller().user(), rq);
    running.computeIfAbsent(handle, k -> ConcurrentHashMap.newKeySet()).add(active);
    // gRPC cancels the call's context at once when the client cancels, its deadline passes or the connection drops;
    // Flight's own cancel callback only arrives after this method returns, too late for a blocking GROUP BY
    io.grpc.Context callContext = io.grpc.Context.current();
    io.grpc.Context.CancellationListener onCallCancelled = c -> rq.cancel();
    callContext.addListener(onCallCancelled, Runnable::run);
    long rows = 0;
    long bytes = 0;
    int batches = 0;
    String outcome = "OK";
    String message = null;
    Schema declared = schemaOf(plan);
    try (rq; VectorSchemaRoot out = VectorSchemaRoot.create(declared, allocator)) {
      BackpressureStrategy.CallbackBackpressureStrategy bp = new BackpressureStrategy.CallbackBackpressureStrategy();
      bp.register(listener);
      // after register(), which installs its own handler: client cancel, deadline, closed result or lost connection
      listener.setOnCancelHandler(() -> {
        rq.cancel();
        bp.interruptWait();
      });
      ArrowReader r = rq.result(); // blocking operators run here; the cancel handler above can interrupt them
      VectorSchemaRoot in = r.getVectorSchemaRoot();
      listener.start(out);
      boolean more = r.loadNextBatch();
      if (!more) out.setRowCount(0);
      do {
        if (more) {
          // zero-copy move into vectors that carry the declared Flight SQL column metadata
          for (int i = 0; i < in.getFieldVectors().size(); i++) {
            in.getVector(i).makeTransferPair(out.getVector(i)).transfer();
          }
          out.setRowCount(in.getRowCount());
          rows += in.getRowCount();
          more = r.loadNextBatch(); // look ahead, so the last batch can carry the completion record
        }
        awaitReady(listener, bp, rq, callContext, limits.idleStream);
        batches++;
        for (org.apache.arrow.vector.FieldVector v : out.getFieldVectors()) bytes += v.getBufferSize();
        if (more) {
          listener.putNext();
        } else {
          // the whole result has been read, so every scan it needed has ended and said whether it was cut
          String cut = rq.cutWarning();
          if (cut != null) {
            outcome = RunningQuery.CUT_OUTCOME;
            message = cut;
          }
          listener.putNext(endRecord(rq.id, rows, batches, started, cut));
        }
      } while (more);
      listener.completed();
    } catch (Throwable e) {
      EngineException ee = rq.translate(e);
      outcome = ee.code();
      message = ee.getMessage();
      try {
        listener.error(FlightErrors.from(ee));
      } catch (RuntimeException ignored) {
        // the client is gone
      }
    } finally {
      callContext.removeListener(onCallCancelled);
      running.computeIfPresent(handle, (k, set) -> {
        set.remove(active);
        return set.isEmpty() ? null : set;
      });
      LOG.log(Level.DEBUG, "query {0} by {1}: {2}, {3} rows in {4} ms", rq.id, m.caller().user(), outcome, rows,
          (System.nanoTime() - started) / 1_000_000);
      history(rq, plan, m.caller().user(), startedAt, started, rows, bytes, outcome, message);
    }
  }

  /**
   * One line in the query history (CWDI-499), after the query's own state is gone. It keeps no values of the query:
   * the plan and the message have them as {@code ?}. Never fails the call.
   */
  private void history(RunningQuery rq, PlannedQuery plan, String user, java.time.Instant startedAt, long started,
                       long rows, long bytes, String outcome, String message) {
    try {
      engine.history().record(new com.crosswalkdata.helix.dataservices.engine.QueryHistory.Entry(
          rq == null ? 0 : rq.id, user, startedAt, rq == null ? 0 : rq.queueMillis(),
          (System.nanoTime() - started) / 1_000_000, rows, outcome,
          com.crosswalkdata.helix.dataservices.engine.HistoryRedaction.message(message), plan.explainWithoutValues(),
          rq == null ? 0 : rq.maxSpillBytes(), rq == null ? List.of() : rq.historyScans(), bytes,
          com.crosswalkdata.helix.dataservices.engine.HistoryRedaction.sqlHash(plan.sql())));
    } catch (RuntimeException e) {
      LOG.log(Level.WARNING, "query history: " + e);
    }
  }

  static void awaitReady(ServerStreamListener listener, BackpressureStrategy.CallbackBackpressureStrategy bp,
                         RunningQuery rq, io.grpc.Context callContext, Duration idle) {
    // gRPC flow control: wait until the client can take more. The ready callback can be missed, so poll too.
    long since = System.nanoTime();
    while (!listener.isReady()) {
      if (listener.isCancelled() || callContext.isCancelled() || rq.cancelledAtNanos() != 0) {
        rq.cancel();
        throw new EngineException("HDS-CANCELLED", "the client cancelled or went away");
      }
      if (!idle.isZero() && !idle.isNegative() && System.nanoTime() - since > idle.toNanos()) {
        // a client that stopped reading would hold the slot, the executor and the scan for good
        rq.cancel();
        throw new EngineException("HDS-TIMEOUT", "the client read none of the result for "
            + (idle.toMillis() < 1000 ? idle.toMillis() + " ms" : idle.toSeconds() + " s")
            + ", so the query was stopped (idle stream timeout)");
      }
      bp.waitForListener(50);
    }
  }

  /**
   * The last batch's app metadata: the query's id, rows, batches and time, and for a result cut at a scan's row limit
   * (CWDI-517) a warning: {@code "warning":{"code":"WARN-ROW-LIMIT","message":...}}. The Helix JDBC driver turns that
   * into an SQLWarning; the message names services, never values.
   */
  public static byte[] endJson(long queryId, long rows, int batches, long millis, String cutWarning) {
    StringBuilder b = new StringBuilder("{\"end\":true,\"queryId\":").append(queryId).append(",\"rows\":").append(rows)
        .append(",\"batches\":").append(batches).append(",\"millis\":").append(millis);
    if (cutWarning != null) {
      b.append(",\"warning\":{\"code\":\"").append(RunningQuery.CUT_OUTCOME).append("\",\"message\":")
          .append(quote(cutWarning)).append('}');
    }
    return b.append('}').toString().getBytes(StandardCharsets.UTF_8);
  }

  private static String quote(String s) {
    try {
      return JSON.writeValueAsString(s);
    } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }

  private ArrowBuf endRecord(long queryId, long rows, int batches, long started, String cutWarning) {
    byte[] json = endJson(queryId, rows, batches, (System.nanoTime() - started) / 1_000_000, cutWarning);
    ArrowBuf buf = allocator.buffer(json.length);
    buf.setBytes(0, json);
    buf.writerIndex(json.length);
    return buf;
  }

  static String firstLine(Throwable e) {
    String m = String.valueOf(e.getMessage());
    return m.lines().filter(l -> !l.isBlank()).findFirst().orElse(e.getClass().getSimpleName());
  }

  // ------------------------------------------------------------------ cancel

  @Override
  public void cancelFlightInfo(CancelFlightInfoRequest request, CallContext ctx, StreamListener<CancelStatus> listener) {
    Caller caller = call(ctx).caller();
    ByteString handle = handleOf(request.getInfo());
    Set<Active> set = handle == null ? null : running.get(handle);
    boolean any = false;
    if (set != null) {
      for (Active a : set) {
        if (a.owner.equals(caller.user())) {
          a.query.cancel();
          any = true;
        }
      }
    }
    if (handle != null && !any) {
      Statement s = statements.get(handle);
      if (s != null && s.owner.equals(caller.user())) {
        statements.remove(handle); // not started yet: it never will be
        any = true;
      }
    }
    listener.onNext(any ? CancelStatus.CANCELLED : CancelStatus.NOT_CANCELLABLE);
    listener.onCompleted();
  }

  private static ByteString handleOf(FlightInfo info) {
    if (info == null || info.getEndpoints().isEmpty()) return null;
    try {
      Any any = Any.parseFrom(info.getEndpoints().get(0).getTicket().getBytes());
      if (any.is(FlightSql.TicketStatementQuery.class)) {
        return any.unpack(FlightSql.TicketStatementQuery.class).getStatementHandle();
      }
      if (any.is(FlightSql.CommandPreparedStatementQuery.class)) {
        return any.unpack(FlightSql.CommandPreparedStatementQuery.class).getPreparedStatementHandle();
      }
    } catch (InvalidProtocolBufferException e) {
      return null;
    }
    return null;
  }

  // ------------------------------------------------------------------ actions

  @Override
  public void listActions(CallContext ctx, StreamListener<ActionType> listener) {
    FlightSqlUtils.FLIGHT_SQL_ACTIONS.forEach(listener::onNext);
    listener.onNext(new ActionType(ACTION_EXPLAIN, "The plan of a SQL query: what each service scan is asked for, "
        + "what is not pushed down, and the executor SQL. Body: the SQL text (UTF-8)."));
    listener.onNext(new ActionType(ACTION_ANNOTATIONS, "A service's description, columns and parameters as JSON. "
        + "Body: {\"project\":\"…\",\"service\":\"…\"} or project.service."));
    listener.onNext(new ActionType(ACTION_PING, "A cheap check that the connection and the session are alive."));
    listener.onNext(new ActionType(ACTION_SIGN_OUT, "Ends the session; its token stops working at once."));
    listener.onNext(new ActionType(CLOSE_SESSION, "As helix.sign-out (Flight session close)."));
    listener.onCompleted();
  }

  @Override
  public void doAction(CallContext ctx, Action action, StreamListener<Result> listener) {
    switch (action.getType()) {
      case ACTION_PING -> {
        call(ctx);
        listener.onNext(new Result("ok".getBytes(StandardCharsets.UTF_8)));
        listener.onCompleted();
      }
      case ACTION_EXPLAIN -> {
        try {
          PlannedQuery p = plan(new String(action.getBody(), StandardCharsets.UTF_8), call(ctx).caller());
          listener.onNext(new Result(p.explain().getBytes(StandardCharsets.UTF_8)));
          listener.onCompleted();
        } catch (RuntimeException e) {
          listener.onError(e);
        }
      }
      case ACTION_ANNOTATIONS -> {
        try {
          listener.onNext(new Result(annotations(call(ctx).caller(), action.getBody())));
          listener.onCompleted();
        } catch (RuntimeException e) {
          listener.onError(e);
        }
      }
      case ACTION_SIGN_OUT -> {
        boolean ended = signOut(ctx);
        listener.onNext(new Result((ended ? "signed out" : "no session").getBytes(StandardCharsets.UTF_8)));
        listener.onCompleted();
      }
      case CLOSE_SESSION -> {
        signOut(ctx);
        ByteBuffer b = new CloseSessionResult(CloseSessionResult.Status.CLOSED).serialize();
        byte[] bytes = new byte[b.remaining()];
        b.get(bytes);
        listener.onNext(new Result(bytes));
        listener.onCompleted();
      }
      default -> super.doAction(ctx, action, listener);
    }
  }

  @Override
  public void closeSession(CloseSessionRequest request, CallContext ctx, StreamListener<CloseSessionResult> listener) {
    signOut(ctx);
    listener.onNext(new CloseSessionResult(CloseSessionResult.Status.CLOSED));
    listener.onCompleted();
  }

  /**
   * Ends the caller's session: its token stops working at once. API tokens are managed in Helix, not here. Prepared
   * statements belong to the user (who may have other sessions) and close on their own when idle.
   */
  private boolean signOut(CallContext ctx) {
    return sessions.signOut(call(ctx).sessionToken());
  }

  private byte[] annotations(Caller caller, byte[] body) {
    String text = new String(body, StandardCharsets.UTF_8).trim();
    String project;
    String service;
    try {
      if (text.startsWith("{")) {
        JsonNode n = JSON.readTree(text);
        project = n.path("project").asText(caller.context().defaultProject());
        service = n.path("service").asText("");
      } else {
        int dot = text.lastIndexOf('.');
        project = dot < 0 ? caller.context().defaultProject() : text.substring(0, dot);
        service = dot < 0 ? text : text.substring(dot + 1);
      }
    } catch (java.io.IOException e) {
      throw FlightErrors.error(CallStatus.INVALID_ARGUMENT, "HDS-NOT-FOUND", "the request is not valid JSON");
    }
    ServiceCatalog.Entry e = catalog.get(project, service).filter(caller.context().visible())
        .orElseThrow(() -> FlightErrors.error(CallStatus.NOT_FOUND, "HDS-NOT-FOUND", "no service "
            + CallMiddleware.printable(project) + "." + CallMiddleware.printable(service) + " that you may query"));
    Map<String, Object> out = com.crosswalkdata.helix.dataservices.engine.ServiceDescriptions.describe(e);
    try {
      return JSON.writeValueAsBytes(out);
    } catch (java.io.IOException ex) {
      throw new IllegalStateException(ex);
    }
  }

  // ------------------------------------------------------------------ metadata

  private List<ServiceCatalog.Entry> visible(Caller caller) {
    return catalog.list(null, null, caller.context().visible());
  }

  private void send(Schema schema, List<Map<String, Object>> rows, ServerStreamListener listener) {
    try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
      FlightMetadata.fill(root, rows);
      listener.start(root);
      listener.putNext();
      listener.completed();
    } catch (RuntimeException e) {
      listener.error(e);
    }
  }

  private static boolean catalogMatches(boolean has, String catalog) {
    return !has || catalog.equalsIgnoreCase(QueryPlanner.CATALOG);
  }

  @Override
  public FlightInfo getFlightInfoSqlInfo(FlightSql.CommandGetSqlInfo cmd, CallContext ctx, FlightDescriptor d) {
    call(ctx);
    return info(cmd, FlightSqlProducer.Schemas.GET_SQL_INFO_SCHEMA, d);
  }

  @Override
  public void getStreamSqlInfo(FlightSql.CommandGetSqlInfo cmd, CallContext ctx, ServerStreamListener listener) {
    sqlInfo.send(cmd.getInfoList(), listener);
  }

  @Override
  public FlightInfo getFlightInfoCatalogs(FlightSql.CommandGetCatalogs cmd, CallContext ctx, FlightDescriptor d) {
    call(ctx);
    return info(cmd, FlightSqlProducer.Schemas.GET_CATALOGS_SCHEMA, d);
  }

  @Override
  public void getStreamCatalogs(CallContext ctx, ServerStreamListener listener) {
    call(ctx);
    send(FlightSqlProducer.Schemas.GET_CATALOGS_SCHEMA, List.of(Map.of("catalog_name", QueryPlanner.CATALOG)),
        listener);
  }

  @Override
  public FlightInfo getFlightInfoSchemas(FlightSql.CommandGetDbSchemas cmd, CallContext ctx, FlightDescriptor d) {
    call(ctx);
    return info(cmd, FlightSqlProducer.Schemas.GET_SCHEMAS_SCHEMA, d);
  }

  @Override
  public void getStreamSchemas(FlightSql.CommandGetDbSchemas cmd, CallContext ctx, ServerStreamListener listener) {
    Caller caller = call(ctx).caller();
    List<Map<String, Object>> rows = new ArrayList<>();
    if (catalogMatches(cmd.hasCatalog(), cmd.getCatalog())) {
      Pattern p = cmd.hasDbSchemaFilterPattern() ? ServiceCatalog.like(cmd.getDbSchemaFilterPattern()) : null;
      Set<String> projects = new LinkedHashSet<>();
      for (ServiceCatalog.Entry e : visible(caller)) projects.add(e.definition().project());
      for (String s : projects) {
        if (p == null || p.matcher(s).matches()) rows.add(Map.of("catalog_name", QueryPlanner.CATALOG,
            "db_schema_name", s));
      }
    }
    send(FlightSqlProducer.Schemas.GET_SCHEMAS_SCHEMA, rows, listener);
  }

  @Override
  public FlightInfo getFlightInfoTables(FlightSql.CommandGetTables cmd, CallContext ctx, FlightDescriptor d) {
    call(ctx);
    return info(cmd, cmd.getIncludeSchema() ? FlightSqlProducer.Schemas.GET_TABLES_SCHEMA
        : FlightSqlProducer.Schemas.GET_TABLES_SCHEMA_NO_SCHEMA, d);
  }

  @Override
  public void getStreamTables(FlightSql.CommandGetTables cmd, CallContext ctx, ServerStreamListener listener) {
    Caller caller = call(ctx).caller();
    List<Map<String, Object>> rows = new ArrayList<>();
    boolean typeOk = cmd.getTableTypesCount() == 0
        || cmd.getTableTypesList().stream().anyMatch(t -> t.equalsIgnoreCase("VIEW"));
    if (catalogMatches(cmd.hasCatalog(), cmd.getCatalog()) && typeOk) {
      Pattern sp = cmd.hasDbSchemaFilterPattern() ? ServiceCatalog.like(cmd.getDbSchemaFilterPattern()) : null;
      String tp = cmd.hasTableNameFilterPattern() ? cmd.getTableNameFilterPattern() : null;
      for (ServiceCatalog.Entry e : catalog.list(null, tp, caller.context().visible())) {
        ServiceDefinition d = e.definition();
        if (sp != null && !sp.matcher(d.project()).matches()) continue;
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("catalog_name", QueryPlanner.CATALOG);
        row.put("db_schema_name", d.project());
        row.put("table_name", d.name());
        row.put("table_type", "VIEW");
        if (cmd.getIncludeSchema()) {
          row.put("table_schema", FlightMetadata.serviceSchema(d, QueryPlanner.CATALOG).serializeAsMessage());
        }
        rows.add(row);
      }
    }
    send(cmd.getIncludeSchema() ? FlightSqlProducer.Schemas.GET_TABLES_SCHEMA
        : FlightSqlProducer.Schemas.GET_TABLES_SCHEMA_NO_SCHEMA, rows, listener);
  }

  @Override
  public FlightInfo getFlightInfoTableTypes(FlightSql.CommandGetTableTypes cmd, CallContext ctx, FlightDescriptor d) {
    call(ctx);
    return info(cmd, FlightSqlProducer.Schemas.GET_TABLE_TYPES_SCHEMA, d);
  }

  @Override
  public void getStreamTableTypes(CallContext ctx, ServerStreamListener listener) {
    call(ctx);
    send(FlightSqlProducer.Schemas.GET_TABLE_TYPES_SCHEMA, List.of(Map.of("table_type", "VIEW")), listener);
  }

  @Override
  public FlightInfo getFlightInfoPrimaryKeys(FlightSql.CommandGetPrimaryKeys cmd, CallContext ctx, FlightDescriptor d) {
    call(ctx);
    return info(cmd, FlightSqlProducer.Schemas.GET_PRIMARY_KEYS_SCHEMA, d);
  }

  @Override
  public void getStreamPrimaryKeys(FlightSql.CommandGetPrimaryKeys cmd, CallContext ctx, ServerStreamListener l) {
    call(ctx);
    send(FlightSqlProducer.Schemas.GET_PRIMARY_KEYS_SCHEMA, List.of(), l);
  }

  @Override
  public FlightInfo getFlightInfoExportedKeys(FlightSql.CommandGetExportedKeys cmd, CallContext ctx, FlightDescriptor d) {
    call(ctx);
    return info(cmd, FlightSqlProducer.Schemas.GET_EXPORTED_KEYS_SCHEMA, d);
  }

  @Override
  public void getStreamExportedKeys(FlightSql.CommandGetExportedKeys cmd, CallContext ctx, ServerStreamListener l) {
    call(ctx);
    send(FlightSqlProducer.Schemas.GET_EXPORTED_KEYS_SCHEMA, List.of(), l);
  }

  @Override
  public FlightInfo getFlightInfoImportedKeys(FlightSql.CommandGetImportedKeys cmd, CallContext ctx, FlightDescriptor d) {
    call(ctx);
    return info(cmd, FlightSqlProducer.Schemas.GET_IMPORTED_KEYS_SCHEMA, d);
  }

  @Override
  public void getStreamImportedKeys(FlightSql.CommandGetImportedKeys cmd, CallContext ctx, ServerStreamListener l) {
    call(ctx);
    send(FlightSqlProducer.Schemas.GET_IMPORTED_KEYS_SCHEMA, List.of(), l);
  }

  @Override
  public FlightInfo getFlightInfoCrossReference(FlightSql.CommandGetCrossReference cmd, CallContext ctx,
                                                FlightDescriptor d) {
    call(ctx);
    return info(cmd, FlightSqlProducer.Schemas.GET_CROSS_REFERENCE_SCHEMA, d);
  }

  @Override
  public void getStreamCrossReference(FlightSql.CommandGetCrossReference cmd, CallContext ctx, ServerStreamListener l) {
    call(ctx);
    send(FlightSqlProducer.Schemas.GET_CROSS_REFERENCE_SCHEMA, List.of(), l);
  }

  @Override
  public FlightInfo getFlightInfoTypeInfo(FlightSql.CommandGetXdbcTypeInfo cmd, CallContext ctx, FlightDescriptor d) {
    call(ctx);
    return info(cmd, FlightSqlProducer.Schemas.GET_TYPE_INFO_SCHEMA, d);
  }

  @Override
  public void getStreamTypeInfo(FlightSql.CommandGetXdbcTypeInfo cmd, CallContext ctx, ServerStreamListener l) {
    call(ctx);
    List<Map<String, Object>> rows = FlightMetadata.typeInfo();
    if (cmd.hasDataType()) rows = rows.stream().filter(r -> r.get("data_type").equals(cmd.getDataType())).toList();
    send(FlightSqlProducer.Schemas.GET_TYPE_INFO_SCHEMA, rows, l);
  }

  /** Open prepared statements (tests and the admin page). */
  public int openPreparedStatements() {
    return prepared.size();
  }

  /** Queries running now. */
  public int runningQueries() {
    return running.values().stream().mapToInt(Set::size).sum();
  }

  @Override
  public void close() {
    sweeper.shutdownNow();
    running.values().forEach(set -> set.forEach(a -> a.query.cancel()));
  }
}
