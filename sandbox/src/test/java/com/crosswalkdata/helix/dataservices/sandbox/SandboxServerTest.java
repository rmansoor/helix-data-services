package com.crosswalkdata.helix.dataservices.sandbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The sandbox as a client sees it, through the Arrow Flight SQL JDBC driver over TLS. */
class SandboxServerTest {
  static Path dir;
  static Properties secrets;
  static SandboxServer server;

  @BeforeAll
  static void start() throws Exception {
    dir = Files.createDirectories(Path.of("target", "sandbox-test")).toAbsolutePath();
    try (var walk = Files.walk(dir)) {
      for (Path p : walk.sorted(java.util.Comparator.reverseOrder()).toList()) if (!p.equals(dir)) Files.delete(p);
    }
    SandboxServer.init(dir.resolve("conf"));
    SandboxServer.init(dir.resolve("conf")); // a second run keeps what is there
    secrets = new Properties();
    try (Reader r = Files.newBufferedReader(dir.resolve("conf/sandbox.properties"))) {
      secrets.load(r);
    }
    server = new SandboxServer(dir.resolve("work"), 1_000_000, "127.0.0.1", freePort(),
        dir.resolve("conf/server.crt"), dir.resolve("conf/server.key"),
        SandboxServer.Credentials.read(dir.resolve("conf/sandbox.properties")));
  }

  @AfterAll
  static void stop() throws Exception {
    server.close();
  }

  static int freePort() throws IOException {
    for (int p = 7760; p < 7800; p++) {
      try (ServerSocket s = new ServerSocket(p, 1, InetAddress.getLoopbackAddress())) {
        return p;
      } catch (IOException busy) {
        // next
      }
    }
    throw new IOException("no free port in 7760-7799");
  }

  static Connection connect(String user, String password) throws SQLException {
    return DriverManager.getConnection("jdbc:arrow-flight-sql://localhost:" + server.port() + "/?user=" + user
        + "&password=" + password + "&useEncryption=true&useSystemTrustStore=false&tlsRootCerts="
        + dir.resolve("conf/server.crt"));
  }

  static Connection analyst() throws SQLException {
    return connect("analyst", secrets.getProperty("user.analyst"));
  }

  static List<List<Object>> rows(Connection c, String sql) throws SQLException {
    List<List<Object>> out = new ArrayList<>();
    try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
      int n = rs.getMetaData().getColumnCount();
      while (rs.next()) {
        List<Object> row = new ArrayList<>();
        for (int i = 1; i <= n; i++) row.add(rs.getObject(i));
        out.add(row);
      }
    }
    return out;
  }

  @Test
  void initMakesACertificateAndRandomSignIns() {
    assertTrue(Files.exists(dir.resolve("conf/server.key")));
    assertTrue(secrets.getProperty("user.analyst").length() >= 20);
    assertFalse(secrets.getProperty("user.analyst").equals(secrets.getProperty("user.viewer")));
  }

  @Test
  void servicesAnswerQueries() throws Exception {
    try (Connection c = analyst()) {
      assertEquals(1_000_000L, ((Number) rows(c, "SELECT COUNT(*) FROM orders").get(0).get(0)).longValue());
      List<List<Object>> regions = rows(c, "SELECT region, COUNT(*) AS n FROM orders GROUP BY region ORDER BY region");
      assertEquals(6, regions.size(), "five regions and NULL: " + regions);
      // the numbers the Windows checklist (CWDI-505, CWDI-504) tells the tester to expect
      assertEquals(98_951L, ((Number) rows(c, "SELECT COUNT(*) FROM orders WHERE region = 'North' "
          + "AND order_date >= DATE '2024-01-01'").get(0).get(0)).longValue());
      assertEquals(10_309L, ((Number) rows(c, "SELECT COUNT(*) FROM orders WHERE region IS NULL").get(0).get(0))
          .longValue());
      List<List<Object>> join = rows(c, "SELECT c.segment, SUM(o.amount) FROM orders o JOIN customers c "
          + "ON o.customer_id = c.customer_id WHERE o.order_date >= DATE '2024-01-01' GROUP BY c.segment "
          + "ORDER BY 1");
      assertEquals(3, join.size());
      assertTrue(join.get(0).get(1) instanceof BigDecimal);
      List<List<Object>> one = rows(c, "SELECT order_id, quantity, unit_price, amount, order_date, ordered_at, "
          + "shipped FROM orders WHERE order_id = 3");
      assertEquals(1, one.size());
      assertEquals(3L, ((Number) one.get(0).get(0)).longValue());
    }
  }

  @Test
  void typeSamplesCarryEveryTypeAndNulls() throws Exception {
    try (Connection c = analyst()) {
      List<List<Object>> all = rows(c, "SELECT * FROM type_samples ORDER BY id");
      assertEquals(4, all.size());
      assertEquals("Zürich – 東京 – Ελλάδα", all.get(1).get(1));
      assertEquals(new BigDecimal("1234.5678"), all.get(0).get(5));
      for (int i = 1; i < all.get(3).size(); i++) assertEquals(null, all.get(3).get(i), "column " + i);
      try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT * FROM type_samples")) {
        var md = rs.getMetaData();
        List<Integer> types = new ArrayList<>();
        for (int i = 1; i <= md.getColumnCount(); i++) types.add(md.getColumnType(i));
        assertEquals(List.of(java.sql.Types.BIGINT, java.sql.Types.VARCHAR, java.sql.Types.BIGINT,
            java.sql.Types.SMALLINT, java.sql.Types.DOUBLE, java.sql.Types.DECIMAL, java.sql.Types.DATE,
            java.sql.Types.TIMESTAMP, java.sql.Types.TIMESTAMP, java.sql.Types.BOOLEAN), types);
      }
    }
  }

  @Test
  void viewerSeesOnlyCustomersAndWrongPasswordsAreRefused() throws Exception {
    try (Connection c = connect("viewer", secrets.getProperty("user.viewer"))) {
      DatabaseMetaData md = c.getMetaData();
      List<String> tables = new ArrayList<>();
      try (ResultSet rs = md.getTables(null, null, "%", null)) {
        while (rs.next()) tables.add(rs.getString("TABLE_NAME"));
      }
      assertEquals(List.of("customers"), tables);
    }
    try (Connection c = analyst(); ResultSet rs = c.getMetaData().getTables(null, null, "%", null)) {
      List<String> tables = new ArrayList<>();
      while (rs.next()) tables.add(rs.getString("TABLE_NAME"));
      assertEquals(List.of("customers", "orders", "orders_slow", "type_samples"), tables.stream().sorted().toList());
    }
    SQLException e = assertThrows(SQLException.class, () -> {
      try (Connection c = connect("analyst", "wrong-password")) {
        rows(c, "SELECT 1");
      }
    });
    assertTrue(String.valueOf(e.getMessage()).toLowerCase().contains("wrong user name or password")
        || String.valueOf(e.getCause()).contains("wrong user name or password"), e.toString());
  }

  /**
   * orders_slow takes about 10 s for a million rows, and stopping the query stops the scan. (The Arrow Flight SQL
   * JDBC driver's cancel() is client-side only, so this closes the statement; ODBC's SQLCancel is checked on Windows.)
   */
  @Test
  void theSlowServiceIsSlowAndStopsWhenTheClientLetsGo() throws Exception {
    try (Connection c = analyst()) {
      Statement st = c.createStatement();
      AtomicReference<Throwable> failed = new AtomicReference<>();
      Thread t = new Thread(() -> {
        try (ResultSet rs = st.executeQuery("SELECT region, SUM(amount) FROM orders_slow GROUP BY region")) {
          while (rs.next()) {
            // drain
          }
        } catch (Throwable x) {
          failed.set(x);
        }
      });
      t.start();
      Thread.sleep(1_500);
      assertTrue(t.isAlive(), "orders_slow should still be running");
      assertEquals(1, server.server().producer().runningQueries());
      long stopped = System.nanoTime();
      st.close();
      long deadline = System.nanoTime() + 4_000_000_000L;
      while (server.server().producer().runningQueries() > 0 && System.nanoTime() < deadline) Thread.sleep(20);
      long ms = (System.nanoTime() - stopped) / 1_000_000;
      assertEquals(0, server.server().producer().runningQueries(), "the query still runs " + ms + " ms after close");
      t.join(10_000);
    }
  }
}
