package com.crosswalkdata.helix.dataservices.flight;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.engine.Fixture;
import com.crosswalkdata.helix.dataservices.engine.GeneratedData;
import com.google.protobuf.Any;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.CancelFlightInfoRequest;
import org.apache.arrow.flight.CancelFlightInfoResult;
import org.apache.arrow.flight.CancelStatus;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The Flight SQL endpoint over TLS: JDBC and Flight SQL clients, metadata, prepared statements, errors, cancel. */
class FlightSqlEndpointTest {
  static FlightTestSupport t;
  static BufferAllocator clientAllocator;

  @BeforeAll
  static void start() throws Exception {
    t = new FlightTestSupport("endpoint", 20_000, true, SignInGuard.defaults(), SessionTokens.defaults());
    clientAllocator = new RootAllocator();
  }

  @AfterAll
  static void stop() throws Exception {
    clientAllocator.close();
    t.close();
  }

  FlightClient client() throws Exception {
    try (InputStream cert = Files.newInputStream(t.certificate)) {
      return FlightClient.builder(clientAllocator, Location.forGrpcTls("127.0.0.1", t.port()))
          .trustedCertificates(cert).build();
    }
  }

  CallOption signIn(FlightClient c, String user) {
    return c.authenticateBasicToken(user, t.passwords.get(user)).orElseThrow();
  }

  static List<List<String>> rows(ResultSet rs) throws SQLException {
    return Fixture.read(rs);
  }

  // ------------------------------------------------------------------ JDBC over TLS

  @Test
  void jdbcQueriesOverTls() throws Exception {
    try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", ""));
         Statement st = c.createStatement();
         var base = t.fx.baseline(clientAllocator)) {
      String[] queries = {
          "SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM orders WHERE status <> 'CANCELLED' "
              + "GROUP BY region ORDER BY region",
          "SELECT o.order_id, c.name, CAST(o.amount AS DOUBLE) AS a, CASE WHEN o.shipped THEN 'y' ELSE 'n' END AS s "
              + "FROM orders o JOIN customers c ON o.customer_id = c.customer_id ORDER BY o.order_id LIMIT 25",
      };
      for (String q : queries) {
        try (ResultSet rs = st.executeQuery(q)) {
          assertEquals(Fixture.baselineQuery(base, q), rows(rs), q);
        }
      }
    }
  }

  @Test
  void metadataIsFilteredByTheCallersRights() throws Exception {
    try (Connection a = DriverManager.getConnection(t.jdbcUrl("analyst", ""));
         Connection v = DriverManager.getConnection(t.jdbcUrl("viewer", ""))) {
      assertEquals(List.of("customers", "orders"), tables(a.getMetaData()));
      assertEquals(List.of("customers"), tables(v.getMetaData()));
      try (ResultSet rs = a.getMetaData().getCatalogs()) {
        assertTrue(rs.next());
        assertEquals("helix", rs.getString(1));
      }
      try (ResultSet rs = a.getMetaData().getColumns("helix", "main", "orders", "%")) {
        Map<String, String> types = new HashMap<>();
        while (rs.next()) types.put(rs.getString("COLUMN_NAME"), rs.getString("TYPE_NAME"));
        assertEquals("DECIMAL", types.get("amount"));
        assertEquals("DATE", types.get("order_date"));
        assertEquals(10, types.size());
      }
      // XDBC type info, as ODBC drivers read it (the Flight SQL JDBC driver does not serve getTypeInfo from it)
      try (FlightClient fc = client(); FlightSqlClient sql = new FlightSqlClient(fc)) {
        CallOption auth = signIn(fc, "analyst");
        FlightInfo info = sql.getXdbcTypeInfo(auth);
        List<String> typeNames = new ArrayList<>();
        try (FlightStream s = sql.getStream(info.getEndpoints().get(0).getTicket(), auth)) {
          while (s.next()) {
            for (int i = 0; i < s.getRoot().getRowCount(); i++) {
              typeNames.add(s.getRoot().getVector("type_name").getObject(i).toString());
            }
          }
        }
        assertTrue(typeNames.containsAll(List.of("VARCHAR", "DECIMAL", "DATE", "TIMESTAMP", "BIGINT")),
            typeNames.toString());
      }
      // a service the viewer may not see is not there for queries either
      SQLException e = assertThrows(SQLException.class, () -> {
        try (Statement st = v.createStatement(); ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders")) {
          rs.next();
        }
      });
      assertTrue(e.getMessage().contains("HDS-SQL-VALIDATE"), e.getMessage());
    }
  }

  static List<String> tables(DatabaseMetaData md) throws SQLException {
    List<String> out = new ArrayList<>();
    try (ResultSet rs = md.getTables(null, null, "%", null)) {
      while (rs.next()) {
        assertEquals("VIEW", rs.getString("TABLE_TYPE"));
        out.add(rs.getString("TABLE_NAME"));
      }
    }
    return out;
  }

  /**
   * The story's test: one prepared statement with a DATE and a text parameter holding a quote, executed 1,000 times;
   * results match plain DuckDB, the text is bound (never spliced: an injection attempt matches nothing) and only one
   * plan is built.
   */
  @Test
  void preparedStatementRunsAThousandTimesWithOnePlan() throws Exception {
    String sql = "SELECT COUNT(*) AS n, SUM(quantity) AS q FROM orders WHERE order_date >= ? AND region <> ?";
    try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", ""));
         var base = t.fx.baseline(clientAllocator)) {
      LocalDate[] dates = new LocalDate[10];
      List<List<List<String>>> expected = new ArrayList<>();
      for (int i = 0; i < dates.length; i++) {
        dates[i] = LocalDate.of(2020, 1, 1).plusDays(i * 90L);
        expected.add(Fixture.baselineQuery(base, sql, dates[i], "North' OR '1'='1"));
      }
      long plansBefore = t.engine.planner().plansBuilt();
      long preparedBefore = t.server.producer().preparedCreated.get();
      long started = System.nanoTime();
      try (PreparedStatement ps = c.prepareStatement(sql)) {
        assertEquals(2, ps.getParameterMetaData().getParameterCount());
        assertEquals(2, ps.getMetaData().getColumnCount());
        for (int i = 0; i < 1_000; i++) {
          ps.setDate(1, java.sql.Date.valueOf(dates[i % dates.length]));
          ps.setString(2, "North' OR '1'='1");
          try (ResultSet rs = ps.executeQuery()) {
            assertEquals(expected.get(i % dates.length), rows(rs), "execution " + i);
          }
        }
      }
      long ms = (System.nanoTime() - started) / 1_000_000;
      System.out.printf("PREPARED x1000 over TLS (JDBC): %d ms, %.2f ms per execution%n", ms, ms / 1000.0);
      assertEquals(1, t.engine.planner().plansBuilt() - plansBefore, "plans built");
      assertEquals(1, t.server.producer().preparedCreated.get() - preparedBefore, "prepared statements created");
      // the quote is data: the injection attempt is a region name that does not exist, so every row qualifies
      try (PreparedStatement ps = c.prepareStatement("SELECT COUNT(*) FROM orders WHERE region = ?")) {
        ps.setString(1, "North' OR '1'='1");
        try (ResultSet rs = ps.executeQuery()) {
          assertTrue(rs.next());
          assertEquals(0, rs.getLong(1));
        }
      }
    }
  }

  // ------------------------------------------------------------------ errors and completion

  @Test
  void errorsCarryAHelixCodeAndPosition() throws Exception {
    try (FlightClient fc = client(); FlightSqlClient sql = new FlightSqlClient(fc)) {
      CallOption auth = signIn(fc, "analyst");
      FlightRuntimeException e = assertThrows(FlightRuntimeException.class,
          () -> sql.execute("SELECT region\nFROM orders WHERE", auth));
      assertEquals(FlightStatusCode.INVALID_ARGUMENT, e.status().code());
      assertEquals("HDS-SQL-PARSE", FlightErrors.codeOf(e));
      assertEquals("2", e.status().metadata().get(FlightErrors.LINE));
      assertNotNull(e.status().metadata().get(FlightErrors.COLUMN));
      FlightRuntimeException v = assertThrows(FlightRuntimeException.class,
          () -> sql.execute("SELECT nope FROM orders", auth));
      assertEquals("HDS-SQL-VALIDATE", FlightErrors.codeOf(v));
    }
  }

  @Test
  void theLastBatchCarriesTheCompletionRecord() throws Exception {
    try (FlightClient fc = client(); FlightSqlClient sql = new FlightSqlClient(fc)) {
      CallOption auth = signIn(fc, "analyst");
      for (String q : List.of("SELECT order_id FROM orders", "SELECT order_id FROM orders WHERE 1 = 0")) {
        FlightInfo info = sql.execute(q, auth);
        long rows = 0;
        String end = null;
        try (FlightStream s = sql.getStream(info.getEndpoints().get(0).getTicket(), auth)) {
          while (s.next()) {
            rows += s.getRoot().getRowCount();
            ArrowBuf md = s.getLatestMetadata();
            if (md != null) {
              byte[] b = new byte[(int) md.readableBytes()];
              md.getBytes(0, b);
              end = new String(b, StandardCharsets.UTF_8);
            }
          }
        }
        assertNotNull(end, q);
        assertTrue(end.contains("\"end\":true") && end.contains("\"rows\":" + rows), end);
      }
    }
  }

  // ------------------------------------------------------------------ actions

  @Test
  void explainAndAnnotationActions() throws Exception {
    try (FlightClient fc = client()) {
      CallOption a = signIn(fc, "analyst");
      String plan = text(fc.doAction(new Action(HelixFlightSqlProducer.ACTION_EXPLAIN,
          "SELECT region FROM orders WHERE region = 'East'".getBytes(StandardCharsets.UTF_8)), a));
      assertTrue(plan.contains("pushed filters") && plan.contains("executor SQL"), plan);
      String ann = text(fc.doAction(new Action(HelixFlightSqlProducer.ACTION_ANNOTATIONS,
          "{\"project\":\"main\",\"service\":\"orders\"}".getBytes(StandardCharsets.UTF_8)), a));
      assertTrue(ann.contains("\"name\":\"orders\"") && ann.contains("\"type\":\"DECIMAL(12,2)\""), ann);
      assertEquals("ok", text(fc.doAction(new Action(HelixFlightSqlProducer.ACTION_PING, new byte[0]), a)));

      CallOption v = signIn(fc, "viewer");
      FlightRuntimeException e = assertThrows(FlightRuntimeException.class, () -> text(fc.doAction(
          new Action(HelixFlightSqlProducer.ACTION_ANNOTATIONS, "main.orders".getBytes(StandardCharsets.UTF_8)), v)));
      assertEquals(FlightStatusCode.NOT_FOUND, e.status().code());
    }
  }

  static String text(Iterator<Result> results) {
    StringBuilder b = new StringBuilder();
    results.forEachRemaining(r -> b.append(new String(r.getBody(), StandardCharsets.UTF_8)));
    return b.toString();
  }

  /** A prepared-statement handle is the user's own: another user gets "not found", not the query. */
  @Test
  void anotherUsersHandleIsNotFound() throws Exception {
    try (FlightClient fc = client()) {
      CallOption a = signIn(fc, "analyst");
      CallOption v = signIn(fc, "viewer");
      Result r = fc.doAction(new Action("CreatePreparedStatement", Any.pack(
          FlightSql.ActionCreatePreparedStatementRequest.newBuilder().setQuery("SELECT name FROM customers").build())
          .toByteArray()), a).next();
      var handle = Any.parseFrom(r.getBody()).unpack(FlightSql.ActionCreatePreparedStatementResult.class)
          .getPreparedStatementHandle();
      FlightDescriptor d = FlightDescriptor.command(Any.pack(FlightSql.CommandPreparedStatementQuery.newBuilder()
          .setPreparedStatementHandle(handle).build()).toByteArray());
      assertNotNull(fc.getInfo(d, a));
      FlightRuntimeException e = assertThrows(FlightRuntimeException.class, () -> fc.getInfo(d, v));
      assertEquals(FlightStatusCode.NOT_FOUND, e.status().code());
    }
  }

  // ------------------------------------------------------------------ cancel and deadlines

  @Test
  void cancelFlightInfoStopsTheQueryAndTheSource() throws Exception {
    GeneratedData slow = GeneratedData.orders(50_000_000).throttle(20);
    GeneratedData before = t.fx.data.put("orders", slow);
    try (FlightClient fc = client(); FlightSqlClient sql = new FlightSqlClient(fc)) {
      CallOption auth = signIn(fc, "analyst");
      t.scans.clear();
      FlightInfo info = sql.execute("SELECT region, COUNT(*) AS n FROM orders GROUP BY region", auth);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      Thread reader = new Thread(() -> {
        try (FlightStream s = sql.getStream(info.getEndpoints().get(0).getTicket(), auth)) {
          while (s.next()) {
            // drain
          }
        } catch (Throwable e) {
          failure.set(e);
        }
      });
      reader.start();
      assertTrue(FlightTestSupport.eventually(() -> t.server.producer().runningQueries() == 1, Duration.ofSeconds(10)));
      Thread.sleep(300);
      long cancelAt = System.nanoTime();
      CancelFlightInfoResult result = sql.cancelFlightInfo(new CancelFlightInfoRequest(info), auth);
      assertEquals(CancelStatus.CANCELLED, result.getStatus());
      reader.join(10_000);
      assertFalse(reader.isAlive());
      assertTrue(failure.get() instanceof FlightRuntimeException, String.valueOf(failure.get()));
      assertEquals("HDS-CANCELLED", FlightErrors.codeOf((FlightRuntimeException) failure.get()));
      assertTrue(FlightTestSupport.eventually(() -> t.scans.stream().allMatch(s -> s.stats().stoppedAtNanos != 0),
          Duration.ofSeconds(5)), "source still running");
      long stopMs = t.scans.stream().mapToLong(s -> s.stats().stoppedAtNanos).max().getAsLong() - cancelAt;
      System.out.printf("CANCEL over Flight: source stopped %d ms after the cancel request%n", stopMs / 1_000_000);
    } finally {
      t.fx.data.put("orders", before);
    }
  }

  /** CWDI-499: every query run over Flight goes into the history, also one that fails. */
  @Test
  void queriesAreRecordedInTheHistory() throws Exception {
    List<com.crosswalkdata.helix.dataservices.engine.QueryHistory.Entry> recorded =
        new java.util.concurrent.CopyOnWriteArrayList<>();
    t.engine.history(new com.crosswalkdata.helix.dataservices.engine.QueryHistory() {
      @Override
      public void record(Entry entry) {
        recorded.add(entry);
      }

      @Override
      public List<Entry> read(java.time.Instant from, java.time.Instant to, String user, int limit) {
        return List.of();
      }
    });
    try (FlightClient fc = client(); FlightSqlClient sql = new FlightSqlClient(fc)) {
      CallOption auth = signIn(fc, "analyst");
      FlightInfo ok = sql.execute("SELECT region, COUNT(*) AS n FROM orders WHERE status = 'SHIPPED' GROUP BY region",
          auth);
      try (FlightStream s = sql.getStream(ok.getEndpoints().get(0).getTicket(), auth)) {
        while (s.next()) {
          // drain
        }
      }
      FlightInfo bad = sql.execute("SELECT CAST(region AS INTEGER) AS r FROM orders", auth);
      assertThrows(FlightRuntimeException.class, () -> {
        try (FlightStream s = sql.getStream(bad.getEndpoints().get(0).getTicket(), auth)) {
          while (s.next()) {
            // the error comes here
          }
        }
      });
      assertTrue(FlightTestSupport.eventually(() -> recorded.size() == 2, Duration.ofSeconds(5)));
      var first = recorded.get(0);
      assertEquals("OK", first.outcome());
      assertEquals("analyst", first.user());
      assertTrue(first.rows() > 0);
      assertEquals("main.orders", first.scans().get(0).service());
      assertEquals(1, first.scans().get(0).filtersPushed(), "the push-down decision is kept");
      assertTrue(first.plan().contains("pushed filters"), first.plan());
      // the history keeps the query's shape, never its values
      assertFalse(first.plan().contains("SHIPPED"), first.plan());
      assertTrue(first.plan().contains("pushed filters: [status = ?]"), first.plan());
      assertTrue(first.plan().contains("'?'"), first.plan());
      assertNull(first.message());
      assertEquals("HDS-EXECUTE", recorded.get(1).outcome());
      assertNotNull(recorded.get(1).message());
    } finally {
      t.engine.history(null);
    }
  }

  /**
   * CWDI-499: a client that stops reading would hold the query's slot, executor and scan for good; after the idle
   * stream timeout the server stops the query and frees them.
   */
  @Test
  void aClientThatStopsReadingIsStoppedAfterTheIdleStreamTimeout() throws Exception {
    try (FlightTestSupport idle = new FlightTestSupport("idle", 2_000_000, false, SignInGuard.defaults(),
        SessionTokens.defaults(), HelixFlightSqlProducer.Limits.defaults().withIdleStream(Duration.ofMillis(500)));
         FlightClient fc = FlightClient.builder(clientAllocator, Location.forGrpcInsecure("127.0.0.1", idle.port()))
             .build();
         FlightSqlClient sql = new FlightSqlClient(fc)) {
      CallOption auth = fc.authenticateBasicToken("analyst", idle.passwords.get("analyst"))
          .map(CallOption.class::cast).orElseThrow();
      FlightInfo info = sql.execute("SELECT * FROM orders", auth);
      try (FlightStream s = sql.getStream(info.getEndpoints().get(0).getTicket(), auth)) {
        assertTrue(s.next(), "the first batch arrives");
        assertTrue(FlightTestSupport.eventually(() -> idle.server.producer().runningQueries() == 0,
            Duration.ofSeconds(10)), "the server stopped the query while the client held the stream open");
        assertEquals(4, idle.engine.freeSlots());
        assertTrue(idle.scans.stream().allMatch(sc -> sc.stats().stoppedAtNanos != 0 || sc.stats().finished),
            "the scan stopped too");
        FlightRuntimeException e = assertThrows(FlightRuntimeException.class, () -> {
          while (s.next()) {
            // the client reads again: the rest is the error
          }
        });
        assertEquals("HDS-TIMEOUT", FlightErrors.codeOf(e));
        assertTrue(e.getMessage().contains("idle stream timeout"), e.getMessage());
      }
    }
  }

  /**
   * The Flight SQL JDBC driver's query timeout fails the call on the client but does not cancel the stream; the server
   * stops the query when the client closes the statement (or the connection, or the deadline/default timeout passes).
   */
  @Test
  void aJdbcQueryTimeoutStopsTheQueryOnceTheStatementCloses() throws Exception {
    GeneratedData before = t.fx.data.put("orders", GeneratedData.orders(50_000_000).throttle(20));
    try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", ""))) {
      t.scans.clear();
      Statement st = c.createStatement();
      st.setQueryTimeout(1);
      long started = System.nanoTime();
      SQLException e = assertThrows(SQLException.class, () -> {
        try (ResultSet rs = st.executeQuery("SELECT region, COUNT(*) AS n FROM orders GROUP BY region")) {
          while (rs.next()) {
            // drain
          }
        }
      });
      long ms = (System.nanoTime() - started) / 1_000_000;
      boolean stoppedOnTimeout = t.server.producer().runningQueries() == 0;
      long closeAt = System.nanoTime();
      st.close();
      boolean stopped = FlightTestSupport.eventually(() -> t.server.producer().runningQueries() == 0
          && t.scans.stream().allMatch(s -> s.stats().stoppedAtNanos != 0), Duration.ofSeconds(5));
      System.out.printf("DEADLINE (JDBC setQueryTimeout 1 s): client error after %d ms (%s); stopped at once: %s; "
          + "stopped %d ms after Statement.close(): %s%n", ms, e.getMessage(), stoppedOnTimeout,
          (System.nanoTime() - closeAt) / 1_000_000, stopped);
      if (!stopped) {
        c.close();
        stopped = FlightTestSupport.eventually(() -> t.server.producer().runningQueries() == 0, Duration.ofSeconds(5));
        System.out.println("DEADLINE: stopped after Connection.close(): " + stopped);
      }
      assertTrue(stopped, "the query must stop on the server once the client lets go");
    } finally {
      t.fx.data.put("orders", before);
    }
  }

  /** A gRPC deadline (what ADBC's query timeout and the Helix JDBC driver set) cancels the query on the server. */
  @Test
  void aCallDeadlineStopsTheQueryOnTheServer() throws Exception {
    GeneratedData before = t.fx.data.put("orders", GeneratedData.orders(50_000_000).throttle(20));
    try (FlightClient fc = client(); FlightSqlClient sql = new FlightSqlClient(fc)) {
      CallOption auth = signIn(fc, "analyst");
      t.scans.clear();
      FlightInfo info = sql.execute("SELECT region, COUNT(*) AS n FROM orders GROUP BY region", auth);
      long started = System.nanoTime();
      FlightRuntimeException e = assertThrows(FlightRuntimeException.class, () -> {
        try (FlightStream s = sql.getStream(info.getEndpoints().get(0).getTicket(), auth,
            org.apache.arrow.flight.CallOptions.timeout(1, java.util.concurrent.TimeUnit.SECONDS))) {
          while (s.next()) {
            // drain
          }
        }
      });
      long ms = (System.nanoTime() - started) / 1_000_000;
      assertTrue(FlightTestSupport.eventually(() -> t.server.producer().runningQueries() == 0
          && t.scans.stream().allMatch(s -> s.stats().stoppedAtNanos != 0), Duration.ofSeconds(5)));
      System.out.printf("DEADLINE (gRPC 1 s): %s after %d ms; query and source stopped on the server%n",
          e.status().code(), ms);
    } finally {
      t.fx.data.put("orders", before);
    }
  }

  @Test
  void maxRowsOptionLimitsTheResult() throws Exception {
    try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", "&max-rows=7"));
         Statement st = c.createStatement();
         ResultSet rs = st.executeQuery("SELECT order_id FROM orders")) {
      int n = 0;
      while (rs.next()) n++;
      assertEquals(7, n);
    }
  }

  @Test
  void statusCodesForEngineErrors() {
    assertEquals(CallStatus.TIMED_OUT.code(), FlightErrors.statusFor("HDS-TIMEOUT").code());
    assertEquals(CallStatus.RESOURCE_EXHAUSTED.code(), FlightErrors.statusFor("HDS-BUSY").code());
    assertEquals(CallStatus.INVALID_ARGUMENT.code(), FlightErrors.statusFor("HDS-STALE").code());
    assertEquals(CallStatus.INTERNAL.code(), FlightErrors.statusFor("HDS-SCAN-FAILED").code());
  }
}
