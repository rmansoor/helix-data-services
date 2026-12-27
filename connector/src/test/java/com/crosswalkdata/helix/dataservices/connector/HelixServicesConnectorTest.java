package com.crosswalkdata.helix.dataservices.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.flight.FlightTestSupport;
import com.crosswalkdata.helix.dataservices.flight.SessionTokens;
import com.crosswalkdata.helix.dataservices.flight.SignInGuard;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pentaho.helix.connector.spi.ConnectionSettings;
import org.pentaho.helix.connector.spi.ConnectorContext;
import org.pentaho.helix.connector.spi.ConnectorException;
import org.pentaho.helix.connector.spi.ConnectorSession;
import org.pentaho.helix.connector.spi.Filter;
import org.pentaho.helix.connector.spi.Namespace;
import org.pentaho.helix.connector.spi.PortableType;
import org.pentaho.helix.connector.spi.ReadRequest;
import org.pentaho.helix.connector.spi.RowStream;
import org.pentaho.helix.connector.spi.TableRef;
import org.pentaho.helix.connector.spi.TableSchema;

/** The connector against a real Helix Data Services endpoint (TLS, sign-in, visibility) over the test services. */
class HelixServicesConnectorTest {

  static FlightTestSupport t;
  static String pem;

  @BeforeAll
  static void start() throws Exception {
    t = new FlightTestSupport("connector", 20_000, true, SignInGuard.defaults(), SessionTokens.defaults());
    pem = Files.readString(t.certificate);
  }

  @AfterAll
  static void stop() throws Exception {
    t.close();
  }

  ConnectorSession open(String user, String password) {
    Map<String, String> s = new HashMap<>();
    s.put("host", "127.0.0.1");
    s.put("port", String.valueOf(t.port()));
    s.put("user", user);
    s.put("caCertificate", pem);
    return new HelixServicesConnector().open(new ConnectionSettings(s), name -> name.equals("password") ? password : null,
        ConnectorContext.of(Duration.ofSeconds(30)));
  }

  @Test
  void browsesProjectsAndTheServicesTheAccountMaySee() {
    try (ConnectorSession s = open("analyst", t.passwords.get("analyst"))) {
      s.test();
      assertEquals(List.of(Namespace.of("main")), s.namespaces());
      List<String> names = s.tables(Namespace.of("main")).stream().map(TableRef::name).sorted().toList();
      assertTrue(names.containsAll(List.of("customers", "orders")), names.toString());
    }
    try (ConnectorSession s = open("viewer", t.passwords.get("viewer"))) {
      assertEquals(List.of("customers"), s.tables(Namespace.of("main")).stream().map(TableRef::name).toList());
      ConnectorException e = assertThrows(ConnectorException.class,
          () -> s.describe(new TableRef(Namespace.of("main"), "orders")));
      assertEquals(ConnectorException.Reason.NOT_FOUND, e.reason());
    }
  }

  @Test
  void describesWithPortableTypes() {
    try (ConnectorSession s = open("analyst", t.passwords.get("analyst"))) {
      TableSchema d = s.describe(new TableRef(Namespace.of("main"), "orders"));
      assertEquals(PortableType.INTEGER, d.column("order_id").orElseThrow().type());
      assertEquals(PortableType.STRING, d.column("region").orElseThrow().type());
      assertEquals(PortableType.DECIMAL, d.column("amount").orElseThrow().type());
      assertEquals(12, d.column("amount").orElseThrow().precision());
      assertEquals(2, d.column("amount").orElseThrow().scale());
      assertEquals(PortableType.DATE, d.column("order_date").orElseThrow().type());
      assertEquals(PortableType.BOOLEAN, d.column("shipped").orElseThrow().type());
    }
  }

  @Test
  void readsWithColumnsFiltersAndLimitPushedDown() {
    try (ConnectorSession s = open("analyst", t.passwords.get("analyst"))) {
      TableRef orders = new TableRef(Namespace.of("main"), "orders");
      ReadRequest r = new ReadRequest(List.of("order_id", "region", "amount", "order_date"),
          List.of(Filter.eq("region", "East"), Filter.of("amount", Filter.Op.GT, new BigDecimal("100.00")),
              Filter.of("order_date", Filter.Op.GE, LocalDate.of(2020, 1, 1))), 0);
      List<Object[]> rows = all(s.read(orders, r));
      assertFalse(rows.isEmpty());
      for (Object[] row : rows) {
        assertEquals(4, row.length);
        assertEquals("East", row[1]);
        assertTrue(((BigDecimal) row[2]).compareTo(new BigDecimal("100.00")) > 0);
        assertTrue(row[0] instanceof Long);
        assertTrue(row[3] instanceof LocalDate);
      }
      // the limit
      assertEquals(5, all(s.read(orders, new ReadRequest(List.of("order_id"), List.of(Filter.eq("region", "East")), 5)))
          .size());
      // IN and IS NULL
      List<Object[]> in = all(s.read(orders, new ReadRequest(List.of("region"),
          List.of(Filter.of("region", Filter.Op.IN, "East", "West"), new Filter("order_id", Filter.Op.IS_NOT_NULL,
              List.of())), 50)));
      assertEquals(50, in.size());
      in.forEach(row -> assertTrue(row[0].equals("East") || row[0].equals("West")));
    }
  }

  @Test
  void aWrongPasswordIsAnAuthFailureAndCarriesNoSecret() {
    String wrong = "not-the-password-" + FlightTestSupport.secret();
    ConnectorException e = assertThrows(ConnectorException.class, () -> open("analyst", wrong));
    assertEquals(ConnectorException.Reason.AUTH, e.reason());
    assertFalse(e.getMessage().contains(wrong));
  }

  @Test
  void aWrongFilterTypeIsRefusedBeforeAnythingRuns() {
    try (ConnectorSession s = open("analyst", t.passwords.get("analyst"))) {
      ConnectorException e = assertThrows(ConnectorException.class, () -> s.read(
          new TableRef(Namespace.of("main"), "orders"), new ReadRequest(List.of(), List.of(Filter.eq("amount", "x")), 0)));
      assertEquals(ConnectorException.Reason.CONFIG, e.reason());
    }
  }

  @Test
  void sqlQuotesNamesAndBindsEveryValue() {
    TableSchema full = new TableSchema(new TableRef(Namespace.of("ma\"in"), "or\"ders"), List.of(
        org.pentaho.helix.connector.spi.Column.of("a", PortableType.STRING),
        org.pentaho.helix.connector.spi.Column.of("b", PortableType.INTEGER)));
    HelixServicesSession.Sql sql = HelixServicesSession.sql(full, full.project(List.of("b")), new ReadRequest(List.of("b"),
        List.of(Filter.eq("A", "x'; DROP"), Filter.of("b", Filter.Op.IN, 1L, 2L),
            new Filter("a", Filter.Op.IS_NULL, List.of())), 7));
    assertEquals("SELECT \"b\" FROM \"ma\"\"in\".\"or\"\"ders\" WHERE \"a\" = ? AND \"b\" IN (?, ?) AND \"a\" IS NULL "
        + "LIMIT 7", sql.text());
    assertEquals(List.of("x'; DROP", 1L, 2L), sql.values());
  }

  static List<Object[]> all(RowStream rows) {
    List<Object[]> out = new ArrayList<>();
    try (rows) {
      for (Object[] r = rows.next(); r != null; r = rows.next()) out.add(r);
    }
    return out;
  }
}
