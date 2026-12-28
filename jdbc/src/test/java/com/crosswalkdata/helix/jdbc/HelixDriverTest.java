package com.crosswalkdata.helix.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.engine.Fixture;
import com.crosswalkdata.helix.dataservices.engine.GeneratedData;
import com.crosswalkdata.helix.dataservices.flight.FlightTestSupport;
import com.crosswalkdata.helix.dataservices.flight.SessionTokens;
import com.crosswalkdata.helix.dataservices.flight.SignInGuard;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Date;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLInvalidAuthorizationSpecException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The driver against a real Helix Data Services endpoint over TLS (the engine's test services: orders, customers),
 * with answers checked against DuckDB's own on the same rows.
 */
class HelixDriverTest {

  static FlightTestSupport t;
  static SessionTokens sessions;
  static BufferAllocator allocator;
  static java.sql.Connection baseline;

  @BeforeAll
  static void start() throws Exception {
    sessions = SessionTokens.defaults();
    t = new FlightTestSupport("jdbc", 20_000, true, SignInGuard.defaults(), sessions);
    allocator = new RootAllocator();
    baseline = t.fx.baseline(allocator);
  }

  @AfterAll
  static void stop() throws Exception {
    baseline.close();
    allocator.close();
    t.close();
  }

  static String url(String extra) {
    return "jdbc:helix://127.0.0.1:" + t.port() + "?tlsRootCerts=" + t.certificate + extra;
  }

  static Connection connect(String user) throws SQLException {
    Properties p = new Properties();
    p.setProperty("user", user);
    p.setProperty("password", t.passwords.get(user));
    return DriverManager.getConnection(url(""), p);
  }

  static List<List<String>> same(Connection c, String sql) throws Exception {
    try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
      List<List<String>> got = Fixture.read(rs);
      assertEquals(Fixture.baselineQuery(baseline, sql), got, sql);
      return got;
    }
  }

  // ------------------------------------------------------------------ URL and sign-in

  @Test
  void theUrlIsCheckedAndUnknownOptionsAreRefused() throws Exception {
    Driver d = DriverManager.getDriver("jdbc:helix://h");
    assertInstanceOf(HelixDriver.class, d);
    assertFalse(d.acceptsURL("jdbc:arrow-flight-sql://h:1"));
    assertNull(d.connect("jdbc:postgresql://h/db", new Properties()), "another driver's URL is not ours");

    HelixUrl u = HelixUrl.parse("jdbc:helix://example.org?project=main&token=x", null);
    assertEquals("example.org", u.host());
    assertEquals(HelixUrl.DEFAULT_PORT, u.port());
    assertEquals("main", u.option("project"));
    assertTrue(u.tls());
    assertEquals("jdbc:helix://example.org:32010?project=main", u.display(), "no secrets in the display form");
    assertEquals("::1", HelixUrl.parse("jdbc:helix://[::1]:7000/?token=x", null).host());

    SQLException typo = assertThrows(SQLException.class, () -> HelixUrl.parse("jdbc:helix://h?projet=main&token=x",
        null));
    assertTrue(typo.getMessage().startsWith("unknown connection option 'projet' in the URL"), typo.getMessage());
    Properties extra = new Properties();
    extra.setProperty("token", "x");
    extra.setProperty("ssl", "true");
    assertTrue(assertThrows(SQLException.class, () -> HelixUrl.parse("jdbc:helix://h", extra)).getMessage()
        .contains("'ssl' in the properties"));
    assertThrows(SQLException.class, () -> HelixUrl.parse("jdbc:helix://h", new Properties()), "no sign-in");
    assertThrows(SQLException.class, () -> HelixUrl.parse("jdbc:helix://h?user=a&token=b", null));
    assertThrows(SQLException.class, () -> HelixUrl.parse("jdbc:helix://h?token=b&tls=maybe", null));
    assertThrows(SQLException.class, () -> HelixUrl.parse("jdbc:helix://h:99999?token=b", null));
    assertThrows(SQLException.class, () -> HelixUrl.parse("jdbc:helix://h/db?token=b", null));
    assertThrows(SQLException.class, () -> HelixUrl.parse("jdbc:helix://h?token=b&maxRows=-1", null));
  }

  @Test
  void signInWithAPasswordOrAnApiTokenAndSignOutOnClose() throws Exception {
    int before = sessions.size();
    try (Connection c = connect("analyst")) {
      assertEquals(before + 1, sessions.size(), "a password sign-in opens a session");
      assertTrue(c.isValid(5));
      assertTrue(c.isReadOnly());
      same(c, "SELECT COUNT(*) AS n FROM orders");
    }
    assertEquals(before, sessions.size(), "closing the connection signs out");

    try (Connection c = DriverManager.getConnection(url("&token=" + t.apiToken))) {
      same(c, "SELECT COUNT(*) AS n FROM customers");
    }

    Properties wrong = new Properties();
    wrong.setProperty("user", "analyst");
    wrong.setProperty("password", "not-the-password");
    SQLException e = assertThrows(SQLException.class, () -> DriverManager.getConnection(url(""), wrong));
    assertInstanceOf(SQLInvalidAuthorizationSpecException.class, e);
    assertEquals("28000", e.getSQLState());

    assertEquals("08001", assertThrows(SQLException.class,
        () -> DriverManager.getConnection(url("&token=" + t.apiToken + "&project=nowhere"))).getSQLState(),
        "an unknown project fails at connect, not at the first query");
  }

  // ------------------------------------------------------------------ queries

  @Test
  void queriesGiveDuckDbsAnswer() throws Exception {
    try (Connection c = connect("analyst")) {
      same(c, "SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM orders GROUP BY region ORDER BY region");
      same(c, "SELECT o.order_id, c.name FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
          + "WHERE o.quantity > 18 ORDER BY o.order_id LIMIT 50");
      same(c, "SELECT order_id, CAST(order_date AS VARCHAR) AS d, CASE WHEN shipped THEN 'y' ELSE 'n' END AS s "
          + "FROM orders WHERE region = 'North' ORDER BY order_id LIMIT 25");
      List<List<String>> all = same(c, "SELECT order_id, amount, order_date FROM orders ORDER BY order_id");
      assertEquals(20_000, all.size(), "every batch is read");
    }
  }

  @Test
  void resultColumnsCarryTheDeclaredTypes() throws Exception {
    try (Connection c = connect("analyst"); Statement st = c.createStatement();
         ResultSet rs = st.executeQuery("SELECT order_id, region, amount, order_date, shipped FROM orders LIMIT 1")) {
      ResultSetMetaData md = rs.getMetaData();
      assertEquals(5, md.getColumnCount());
      assertEquals(Types.VARCHAR, md.getColumnType(2));
      assertEquals(Types.DECIMAL, md.getColumnType(3));
      assertEquals(12, md.getPrecision(3));
      assertEquals(2, md.getScale(3));
      assertEquals(Types.DATE, md.getColumnType(4));
      assertEquals(Types.BOOLEAN, md.getColumnType(5));
      assertTrue(rs.next());
      assertInstanceOf(BigDecimal.class, rs.getObject(3));
      assertInstanceOf(Date.class, rs.getDate(4));
      assertTrue(rs.getStatement() == st, "the result knows its statement");
      assertFalse(rs.next());
      assertEquals(ResultSet.TYPE_FORWARD_ONLY, rs.getType());
      assertThrows(SQLException.class, rs::previous);
    }
  }

  @Test
  void aResultCutAtARowLimitCarriesAWarning() throws Exception {
    t.fx.cutAt.put("orders", 300L);
    List<String> outcomes = new java.util.concurrent.CopyOnWriteArrayList<>();
    t.engine.history(new com.crosswalkdata.helix.dataservices.engine.QueryHistory() {
      @Override
      public void record(Entry e) {
        outcomes.add(e.outcome());
      }

      @Override
      public List<Entry> read(java.time.Instant from, java.time.Instant to, String user, int limit) {
        return List.of();
      }
    });
    try (Connection c = connect("analyst"); Statement st = c.createStatement()) {
      int n = 0;
      try (ResultSet rs = st.executeQuery("SELECT order_id FROM orders ORDER BY order_id")) {
        assertNull(rs.getWarnings(), "the warning comes with the last batch");
        while (rs.next()) n++;
        java.sql.SQLWarning w = rs.getWarnings();
        assertNotNull(w, "the result says it is cut");
        assertEquals("01000", w.getSQLState());
        assertTrue(w.getMessage().startsWith("WARN-ROW-LIMIT: the result is cut: the scan of main.orders stopped at "
            + "its row limit"), w.getMessage());
      }
      assertEquals(300, n, "the rows read up to the limit");
      assertNotNull(st.getWarnings(), "the statement has it too");
      // the server records the query just after the stream's end
      assertTrue(FlightTestSupport.eventually(() -> outcomes.contains("WARN-ROW-LIMIT"),
          java.time.Duration.ofSeconds(5)), "the history says the result was cut: " + outcomes);
      t.fx.cutAt.remove("orders");
      try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders")) {
        assertTrue(rs.next());
        assertNull(rs.getWarnings());
      }
      assertNull(st.getWarnings(), "a new run starts without the last one's warnings");
    } finally {
      t.fx.cutAt.remove("orders");
      t.engine.history(null);
    }
  }

  @Test
  void maxRowsReachesTheServerAndTheScan() throws Exception {
    try (Connection c = connect("analyst"); Statement st = c.createStatement()) {
      st.setMaxRows(7);
      t.scans.clear();
      int n = 0;
      try (ResultSet rs = st.executeQuery("SELECT order_id FROM orders")) {
        while (rs.next()) n++;
      }
      assertEquals(7, n);
      long read = t.scans.stream().mapToLong(s -> s.stats().rowsRead.get()).sum();
      assertTrue(read < 20_000, "the limit reached the scan: it read " + read + " of 20000 rows");
    }
    try (Connection c = DriverManager.getConnection(url("&token=" + t.apiToken + "&maxRows=3"));
         Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT order_id FROM orders")) {
      int n = 0;
      while (rs.next()) n++;
      assertEquals(3, n, "maxRows in the URL is every statement's default");
    }
  }

  @Test
  void onlyQueriesRun() throws Exception {
    try (Connection c = connect("analyst"); Statement st = c.createStatement()) {
      assertEquals("25006", assertThrows(SQLException.class, () -> st.executeUpdate("DELETE FROM orders"))
          .getSQLState());
      assertThrows(SQLException.class, () -> c.prepareCall("CALL x()"));
      SQLException bad = assertThrows(SQLException.class, () -> st.executeQuery("SELEC 1"));
      assertTrue(bad.getMessage().startsWith("HDS-SQL"), bad.getMessage());
      assertEquals("42000", bad.getSQLState());
    }
  }

  // ------------------------------------------------------------------ prepared statements

  @Test
  void preparedStatementsAreTypedBeforeTheyRun() throws Exception {
    String sql = "SELECT order_id, amount FROM orders WHERE order_date >= ? AND quantity > ? ORDER BY order_id";
    try (Connection c = connect("analyst"); PreparedStatement ps = c.prepareStatement(sql)) {
      ResultSetMetaData md = ps.getMetaData();
      assertEquals("order_id", md.getColumnName(1));
      assertEquals(Types.DECIMAL, md.getColumnType(2));
      ParameterMetaData pm = ps.getParameterMetaData();
      assertEquals(2, pm.getParameterCount());
      assertEquals(Types.DATE, pm.getParameterType(1));
      assertEquals("DATE", pm.getParameterTypeName(1));
      assertEquals(ParameterMetaData.parameterModeIn, pm.getParameterMode(2));

      assertEquals("07002", assertThrows(SQLException.class, ps::executeQuery).getSQLState(), "no values yet");
      assertEquals("22018", assertThrows(SQLException.class, () -> ps.setString(2, "many")).getSQLState());
      assertEquals("07009", assertThrows(SQLException.class, () -> ps.setInt(3, 1)).getSQLState());

      for (String day : List.of("2023-06-01", "2024-01-15")) {
        ps.setDate(1, Date.valueOf(day));
        ps.setInt(2, 17);
        try (ResultSet rs = ps.executeQuery()) {
          assertEquals(Fixture.baselineQuery(baseline, sql.replaceFirst("\\?", "DATE '" + day + "'")
              .replace("?", "17")), Fixture.read(rs), day);
        }
      }
    }
  }

  // ------------------------------------------------------------------ timeout and cancel

  /** The query timeout is a gRPC deadline: the server stops the query when it passes, not when the client lets go. */
  @Test
  void theQueryTimeoutStopsTheQueryOnTheServer() throws Exception {
    GeneratedData before = t.fx.data.put("orders", GeneratedData.orders(50_000_000).throttle(20));
    try (Connection c = connect("analyst"); Statement st = c.createStatement()) {
      st.setQueryTimeout(1);
      t.scans.clear();
      long started = System.nanoTime();
      SQLException e = assertThrows(SQLException.class, () -> {
        try (ResultSet rs = st.executeQuery("SELECT region, COUNT(*) AS n FROM orders GROUP BY region")) {
          while (rs.next()) {
            // drain
          }
        }
      });
      long ms = (System.nanoTime() - started) / 1_000_000;
      assertInstanceOf(SQLTimeoutException.class, e, e.getMessage());
      assertTrue(ms < 5_000, "the timeout came after " + ms + " ms");
      // The statement and connection are still open: the deadline alone stops the query.
      assertTrue(FlightTestSupport.eventually(() -> t.server.producer().runningQueries() == 0
          && t.scans.stream().allMatch(s -> s.stats().stoppedAtNanos != 0), Duration.ofSeconds(5)),
          "the query still runs on the server");
      System.out.printf("JDBC TIMEOUT 1 s: %s after %d ms; stopped on the server%n", e.getSQLState(), ms);
    } finally {
      t.fx.data.put("orders", before);
    }
  }

  @Test
  void cancelStopsTheQueryOnTheServer() throws Exception {
    GeneratedData before = t.fx.data.put("orders", GeneratedData.orders(50_000_000).throttle(20));
    try (Connection c = connect("analyst"); Statement st = c.createStatement()) {
      t.scans.clear();
      AtomicReference<Throwable> failure = new AtomicReference<>();
      Thread reader = new Thread(() -> {
        try (ResultSet rs = st.executeQuery("SELECT region, COUNT(*) AS n FROM orders GROUP BY region")) {
          while (rs.next()) {
            // drain
          }
        } catch (Throwable x) {
          failure.set(x);
        }
      });
      reader.start();
      assertTrue(FlightTestSupport.eventually(() -> t.server.producer().runningQueries() == 1, Duration.ofSeconds(10)));
      Thread.sleep(300);
      st.cancel();
      reader.join(10_000);
      assertFalse(reader.isAlive());
      assertInstanceOf(SQLException.class, failure.get());
      assertEquals("HY008", ((SQLException) failure.get()).getSQLState(), failure.get().getMessage());
      assertTrue(FlightTestSupport.eventually(() -> t.server.producer().runningQueries() == 0
          && t.scans.stream().allMatch(s -> s.stats().stoppedAtNanos != 0), Duration.ofSeconds(5)));
    } finally {
      t.fx.data.put("orders", before);
    }
  }

  @Test
  void closingAResultEarlyStopsTheQuery() throws Exception {
    GeneratedData before = t.fx.data.put("orders", GeneratedData.orders(5_000_000).throttle(5));
    try (Connection c = connect("analyst"); Statement st = c.createStatement()) {
      ResultSet rs = st.executeQuery("SELECT order_id FROM orders");
      assertTrue(rs.next());
      rs.close();
      assertTrue(FlightTestSupport.eventually(() -> t.server.producer().runningQueries() == 0, Duration.ofSeconds(5)));
    } finally {
      t.fx.data.put("orders", before);
    }
  }

  // ------------------------------------------------------------------ metadata

  @Test
  void metadataListsWhatTheCallerMaySee() throws Exception {
    try (Connection c = connect("analyst")) {
      DatabaseMetaData md = c.getMetaData();
      assertEquals("Helix Data Services", md.getDatabaseProductName());
      assertEquals("project", md.getSchemaTerm());
      assertTrue(md.isReadOnly());
      List<String> catalogs = column(md.getCatalogs(), "TABLE_CAT");
      assertEquals(1, catalogs.size());
      assertEquals(catalogs.get(0), c.getCatalog());
      assertTrue(column(md.getSchemas(), "TABLE_SCHEM").contains("main"));
      List<String> tables = column(md.getTables(null, "main", "%", null), "TABLE_NAME");
      assertTrue(tables.containsAll(List.of("orders", "customers")), tables.toString());

      try (ResultSet cols = md.getColumns(null, "main", "orders", "%")) {
        int n = 0;
        while (cols.next()) {
          n++;
          assertEquals(n, cols.getInt("ORDINAL_POSITION"));
          if (cols.getString("COLUMN_NAME").equals("amount")) {
            assertEquals(Types.DECIMAL, cols.getInt("DATA_TYPE"));
            assertEquals(12, cols.getInt("COLUMN_SIZE"));
            assertEquals(2, cols.getInt("DECIMAL_DIGITS"));
          }
          if (cols.getString("COLUMN_NAME").equals("order_id")) {
            assertEquals("NO", cols.getString("IS_NULLABLE"));
            assertEquals(DatabaseMetaData.columnNoNulls, cols.getInt("NULLABLE"));
          }
        }
        assertEquals(10, n);
      }
      assertEquals(List.of("amount"), column(md.getColumns(null, "main", "orders", "am%"), "COLUMN_NAME"));
      assertFalse(column(md.getTypeInfo(), "TYPE_NAME").isEmpty());
      assertTrue(column(md.getPrimaryKeys(null, "main", "orders"), "COLUMN_NAME").isEmpty());
    }
    try (Connection c = connect("viewer")) {
      assertEquals(List.of("customers"), column(c.getMetaData().getTables(null, null, "%", null), "TABLE_NAME"),
          "metadata is filtered by the caller's rights");
    }
  }

  /** Every capability question has an answer someone chose: none falls through to a default. */
  @Test
  void everyCapabilityHasADeliberateAnswer() throws Exception {
    try (Connection c = connect("analyst")) {
      DatabaseMetaData md = c.getMetaData();
      List<String> missing = new ArrayList<>();
      for (Method m : DatabaseMetaData.class.getMethods()) {
        if (m.getParameterCount() > 0 && m.getReturnType() != boolean.class) continue;
        if (m.getParameterCount() > 0 && !List.of(int.class, int.class).containsAll(List.of(m.getParameterTypes()))) {
          continue;
        }
        Object[] args = new Object[m.getParameterCount()];
        for (int i = 0; i < args.length; i++) args[i] = ResultSet.TYPE_FORWARD_ONLY;
        try {
          Object v = m.invoke(md, args);
          if (v instanceof ResultSet rs) rs.close();
        } catch (java.lang.reflect.InvocationTargetException e) {
          if (e.getCause().getMessage() != null && e.getCause().getMessage().contains("has no answer")) {
            missing.add(m.getName());
          }
        }
      }
      assertEquals(List.of(), missing);
      assertTrue(md.supportsResultSetType(ResultSet.TYPE_FORWARD_ONLY));
      assertFalse(md.supportsResultSetType(ResultSet.TYPE_SCROLL_INSENSITIVE));
      assertFalse(md.supportsTransactions());
    }
  }

  /** The null ordering the metadata reports is the one queries have. */
  @Test
  void nullOrderingIsReportedAsItIs() throws Exception {
    try (Connection c = connect("analyst"); Statement st = c.createStatement()) {
      DatabaseMetaData md = c.getMetaData();
      List<String> asc = column(st.executeQuery("SELECT region FROM orders ORDER BY region"), "region");
      List<String> desc = column(st.executeQuery("SELECT region FROM orders ORDER BY region DESC"), "region");
      boolean ascNullsLast = asc.get(asc.size() - 1) == null && asc.get(0) != null;
      boolean descNullsLast = desc.get(desc.size() - 1) == null && desc.get(0) != null;
      System.out.printf("NULL ORDER: ASC nulls %s, DESC nulls %s%n", ascNullsLast ? "last" : "first",
          descNullsLast ? "last" : "first");
      assertEquals(ascNullsLast && descNullsLast, md.nullsAreSortedAtEnd());
      assertEquals(!ascNullsLast && !descNullsLast, md.nullsAreSortedAtStart());
      assertEquals(ascNullsLast && !descNullsLast, md.nullsAreSortedHigh());
      assertEquals(!ascNullsLast && descNullsLast, md.nullsAreSortedLow());
    }
  }

  static List<String> column(ResultSet rs, String name) throws SQLException {
    List<String> out = new ArrayList<>();
    try (rs) {
      while (rs.next()) out.add(rs.getString(name));
    }
    return out;
  }
}
