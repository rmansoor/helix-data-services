package com.crosswalkdata.helix.dataservices.flight;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.grpc.CredentialCallOption;
import org.apache.arrow.flight.auth2.BearerCredentialWriter;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;

/** Sign-in: lockout, session token TTL and sign-out, API tokens, connection options, and TLS being required. */
class SignInTest {

  /** A clock the test moves by hand. */
  static final class TestClock extends Clock {
    Instant now = Instant.parse("2026-12-27T10:00:00Z");

    @Override
    public java.time.ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(java.time.ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return now;
    }

    void advance(Duration d) {
      now = now.plus(d);
    }
  }

  static Caller someone() {
    return new Caller("someone", QueryContext.ALL);
  }

  @Test
  void guardLocksOutAfterRepeatedFailuresAndForgetsAfterTheWindow() {
    TestClock clock = new TestClock();
    SignInGuard g = new SignInGuard(3, Duration.ofHours(24), clock);
    g.failed("10.0.0.1");
    g.failed("10.0.0.1");
    assertFalse(g.isBlocked("10.0.0.1"));
    g.succeeded("10.0.0.1"); // a success clears the count, like the server's sign-in page
    assertEquals(0, g.failures("10.0.0.1"));
    for (int i = 0; i < 3; i++) g.failed("10.0.0.1");
    assertTrue(g.isBlocked("10.0.0.1"));
    assertFalse(g.isBlocked("10.0.0.2"));
    clock.advance(Duration.ofHours(23));
    assertTrue(g.isBlocked("10.0.0.1"));
    clock.advance(Duration.ofHours(2));
    assertFalse(g.isBlocked("10.0.0.1"));
  }

  /** CWDI-508: one's own successful sign-ins don't reset the count of guesses at someone else's password. */
  @Test
  void aSuccessClearsOnlyTheUsersOwnCountForTheAddress() {
    TestClock clock = new TestClock();
    SignInGuard g = new SignInGuard(3, Duration.ofHours(24), clock);
    for (int i = 0; i < 3; i++) {
      assertFalse(g.isBlocked("10.0.0.1", "victim"));
      g.failed("10.0.0.1", "victim");
      g.succeeded("10.0.0.1", "attacker"); // clears the address count and the attacker's own
    }
    assertEquals(0, g.failures("10.0.0.1"));
    assertEquals(3, g.failures("10.0.0.1", "victim"));
    assertTrue(g.isBlocked("10.0.0.1", "victim"));
    assertFalse(g.isBlocked("10.0.0.1", "attacker"));
    assertFalse(g.isBlocked("10.0.0.2", "victim"), "the count is per address");
    g.succeeded("10.0.0.1", "someone-else");
    assertTrue(g.isBlocked("10.0.0.1", "victim"));
    // the address count still locks everyone out at the address, as on the server
    for (int i = 0; i < 3; i++) g.failed("10.0.0.1", "user" + i);
    assertTrue(g.isBlocked("10.0.0.1", "attacker"));
    g.clear("10.0.0.1", "victim");
    assertFalse(g.isUserBlocked("10.0.0.1", "victim"));
    assertTrue(g.isBlocked("10.0.0.1", "victim"), "the address is still locked");
    g.failed("10.0.0.1", "victim");
    g.clear("10.0.0.1"); // unlocks the address and everyone at it
    assertFalse(g.isBlocked("10.0.0.1", "attacker"));
    assertFalse(g.isBlocked("10.0.0.1", "victim"));
    clock.advance(Duration.ofHours(25));
    assertEquals(0, g.failures("10.0.0.1", "user0"));
  }

  @Test
  void anotherAccountsSuccessDoesNotResetGuessesAtAPassword() throws Exception {
    SignInGuard guard = new SignInGuard(3, Duration.ofHours(24), Clock.systemUTC());
    try (FlightTestSupport t = new FlightTestSupport("per-user", 1_000, false, guard, SessionTokens.defaults());
         BufferAllocator a = new RootAllocator();
         FlightClient c = FlightClient.builder(a, Location.forGrpcInsecure("127.0.0.1", t.port())).build()) {
      String wrong = "wrong-" + FlightTestSupport.secret();
      for (int i = 0; i < 3; i++) {
        FlightRuntimeException e = assertThrows(FlightRuntimeException.class,
            () -> c.authenticateBasicToken("analyst", wrong));
        assertEquals("HDS-SIGNIN", FlightErrors.codeOf(e));
        assertTrue(c.authenticateBasicToken("viewer", t.passwords.get("viewer")).isPresent());
      }
      FlightRuntimeException locked = assertThrows(FlightRuntimeException.class,
          () -> c.authenticateBasicToken("analyst", t.passwords.get("analyst")));
      assertEquals("HDS-SIGNIN-LOCKED", FlightErrors.codeOf(locked));
      assertTrue(c.authenticateBasicToken("viewer", t.passwords.get("viewer")).isPresent(),
          "the other account is not locked out");
      guard.clear("127.0.0.1", "analyst");
      assertTrue(c.authenticateBasicToken("analyst", t.passwords.get("analyst")).isPresent());
    }
  }

  @Test
  void sessionTokensExpireWhenIdleAtTheirMaximumLifetimeAndOnSignOut() {
    TestClock clock = new TestClock();
    SessionTokens s = new SessionTokens(Duration.ofMinutes(30), Duration.ofHours(2), 100, clock);
    String a = s.issue(someone());
    assertTrue(s.use(a).isPresent());
    clock.advance(Duration.ofMinutes(29));
    assertTrue(s.use(a).isPresent(), "use refreshes the idle timer");
    clock.advance(Duration.ofMinutes(29));
    assertTrue(s.use(a).isPresent());
    clock.advance(Duration.ofMinutes(31));
    assertTrue(s.use(a).isEmpty(), "idle for longer than the TTL");

    String b = s.issue(someone());
    for (int i = 0; i < 4; i++) {
      clock.advance(Duration.ofMinutes(25));
      assertTrue(s.use(b).isPresent());
    }
    clock.advance(Duration.ofMinutes(25)); // 2 h 30 min after sign-in
    assertTrue(s.use(b).isEmpty(), "past the maximum lifetime");

    String c = s.issue(someone());
    assertTrue(s.signOut(c));
    assertTrue(s.use(c).isEmpty());
    assertFalse(s.signOut(c));
    assertTrue(s.use("hds.not-a-token").isEmpty());
    assertTrue(s.use(c.substring(0, c.length() - 1)).isEmpty());
  }

  /** Captures the sign-in log to prove no password or token is written. */
  static final class Captured extends Handler {
    final List<String> lines = new CopyOnWriteArrayList<>();

    @Override
    public void publish(LogRecord r) {
      String m = r.getMessage();
      if (r.getParameters() != null) m = java.text.MessageFormat.format(m, r.getParameters());
      lines.add(m);
    }

    @Override
    public void flush() {
    }

    @Override
    public void close() {
    }
  }

  @Test
  void repeatedFailedSignInsLockTheAddressOut() throws Exception {
    Logger log = Logger.getLogger("com.crosswalkdata.helix.dataservices.flight.signin");
    Captured captured = new Captured();
    log.addHandler(captured);
    SignInGuard guard = new SignInGuard(3, Duration.ofHours(24), Clock.systemUTC());
    try (FlightTestSupport t = new FlightTestSupport("lockout", 1_000, false, guard, SessionTokens.defaults());
         BufferAllocator a = new RootAllocator();
         FlightClient c = FlightClient.builder(a, Location.forGrpcInsecure("127.0.0.1", t.port())).build()) {
      String wrong = "wrong-" + FlightTestSupport.secret();
      for (int i = 0; i < 3; i++) {
        FlightRuntimeException e = assertThrows(FlightRuntimeException.class,
            () -> c.authenticateBasicToken("analyst", wrong));
        assertEquals(FlightStatusCode.UNAUTHENTICATED, e.status().code());
        assertEquals("HDS-SIGNIN", FlightErrors.codeOf(e));
      }
      // now even the right password is refused
      FlightRuntimeException locked = assertThrows(FlightRuntimeException.class,
          () -> c.authenticateBasicToken("analyst", t.passwords.get("analyst")));
      assertEquals("HDS-SIGNIN-LOCKED", FlightErrors.codeOf(locked));
      // and so is an API token from the same address
      CallOption token = new CredentialCallOption(new BearerCredentialWriter(t.apiToken));
      FlightRuntimeException tokenLocked = assertThrows(FlightRuntimeException.class,
          () -> c.doAction(new Action(HelixFlightSqlProducer.ACTION_PING, new byte[0]), token).next());
      assertEquals("HDS-SIGNIN-LOCKED", FlightErrors.codeOf(tokenLocked));
      // an administrator unlocks it
      guard.clear("127.0.0.1");
      assertTrue(c.authenticateBasicToken("analyst", t.passwords.get("analyst")).isPresent());

      assertFalse(captured.lines.isEmpty(), "failures are logged");
      for (String line : captured.lines) {
        assertFalse(line.contains(wrong) || line.contains(t.passwords.get("analyst")) || line.contains(t.apiToken),
            "a secret reached the log: " + line);
      }
    } finally {
      log.removeHandler(captured);
    }
  }

  @Test
  void signOutEndsTheSessionTokenAndApiTokensWork() throws Exception {
    try (FlightTestSupport t = new FlightTestSupport("signout", 1_000, false, SignInGuard.defaults(),
        SessionTokens.defaults());
         BufferAllocator a = new RootAllocator();
         FlightClient c = FlightClient.builder(a, Location.forGrpcInsecure("127.0.0.1", t.port())).build()) {
      CallOption session = c.authenticateBasicToken("analyst", t.passwords.get("analyst")).orElseThrow();
      Action ping = new Action(HelixFlightSqlProducer.ACTION_PING, new byte[0]);
      assertEquals("ok", FlightSqlEndpointTest.text(c.doAction(ping, session)));
      assertEquals("signed out", FlightSqlEndpointTest.text(c.doAction(
          new Action(HelixFlightSqlProducer.ACTION_SIGN_OUT, new byte[0]), session)));
      FlightRuntimeException ended = assertThrows(FlightRuntimeException.class,
          () -> FlightSqlEndpointTest.text(c.doAction(ping, session)));
      assertEquals(FlightStatusCode.UNAUTHENTICATED, ended.status().code());
      assertEquals("HDS-SESSION-ENDED", FlightErrors.codeOf(ended));

      CallOption token = new CredentialCallOption(new BearerCredentialWriter(t.apiToken));
      assertEquals("ok", FlightSqlEndpointTest.text(c.doAction(ping, token)));
      CallOption bad = new CredentialCallOption(new BearerCredentialWriter("not-" + t.apiToken));
      FlightRuntimeException e = assertThrows(FlightRuntimeException.class,
          () -> FlightSqlEndpointTest.text(c.doAction(ping, bad)));
      assertEquals("HDS-SIGNIN", FlightErrors.codeOf(e));

      FlightRuntimeException none = assertThrows(FlightRuntimeException.class,
          () -> FlightSqlEndpointTest.text(c.doAction(ping)));
      assertEquals(FlightStatusCode.UNAUTHENTICATED, none.status().code());
    }
  }

  @Test
  void unknownConnectionOptionsAreRefusedAndKnownOnesWork() throws Exception {
    try (FlightTestSupport t = new FlightTestSupport("options", 1_000, false, SignInGuard.defaults(),
        SessionTokens.defaults())) {
      SQLException e = assertThrows(SQLException.class, () -> {
        try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", "&cacheFolder=/tmp/x"));
             Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT 1")) {
          rs.next();
        }
      });
      assertTrue(String.valueOf(e.getMessage()).contains("HDS-OPTION") || causeContains(e, "HDS-OPTION"),
          e.toString());
      SQLException p = assertThrows(SQLException.class, () -> {
        try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", "&project=nosuch"));
             Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT 1")) {
          rs.next();
        }
      });
      assertTrue(causeContains(p, "there is no project"), p.toString());
      // a setting of the ODBC driver itself, which it forwards as a header, is ignored
      try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", "&chunkBufferCapacity=8"));
           Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM customers")) {
        assertTrue(rs.next());
      }
      // the sales project exists but has no services: unqualified names now resolve there, qualified ones still work
      try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", "&project=sales"));
           Statement st = c.createStatement()) {
        try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM main.customers")) {
          assertTrue(rs.next());
        }
        SQLException unq = assertThrows(SQLException.class, () -> {
          try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM customers")) {
            rs.next();
          }
        });
        assertTrue(causeContains(unq, "HDS-SQL-VALIDATE"), unq.toString());
      }
    }
  }

  /**
   * CWDI-498: no connection option reads or writes server files. Options that name files, folders, databases or
   * settings are each refused or ignored, never used, and nothing appears on disk.
   */
  @Test
  void noConnectionOptionTouchesTheFileSystem() throws Exception {
    java.nio.file.Path outside = java.nio.file.Files.createTempDirectory("hds-options");
    String o = java.net.URLEncoder.encode(outside.toString(), java.nio.charset.StandardCharsets.UTF_8);
    List<String> options = List.of("cacheFolder", "logFile", "temp_directory", "tempDirectory", "spillFolder",
        "database", "catalog", "schema", "attach", "init", "initSql", "extension", "extensionDirectory", "config",
        "profiling_output", "trustStore", "keyStore", "historyFile", "workFolder", "pipeline", "service");
    try (FlightTestSupport t = new FlightTestSupport("fs-options", 1_000, false, SignInGuard.defaults(),
        SessionTokens.defaults())) {
      for (String name : options) {
        for (String value : List.of(o, o + "%2Fx.duckdb", "..%2F..%2Fetc%2Fpasswd")) {
          try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", "&" + name + "=" + value));
               Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM customers")) {
            rs.next(); // ignored as a setting of the client itself: allowed, and changes nothing on the server
          } catch (SQLException refused) {
            // refused as unknown, or (catalog, schema) a session option the server doesn't offer
            assertTrue(causeContains(refused, "HDS-OPTION") || causeContains(refused, "UNIMPLEMENTED"),
                name + ": " + refused);
          }
        }
      }
      for (String project : List.of("..%2F..%2Fetc", "%2Fetc%2Fpasswd", o)) {
        SQLException e = assertThrows(SQLException.class, () -> {
          try (Connection c = DriverManager.getConnection(t.jdbcUrl("analyst", "&project=" + project));
               Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT 1")) {
            rs.next();
          }
        });
        assertTrue(causeContains(e, "there is no project"), project + ": " + e);
      }
    }
    try (var files = java.nio.file.Files.list(outside)) {
      assertEquals(0, files.count(), "a connection option wrote a file");
    }
  }

  static boolean causeContains(Throwable e, String text) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (String.valueOf(t.getMessage()).contains(text)) return true;
    }
    return false;
  }

  @Test
  void plainTextIsRefusedOffLoopback() {
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new HelixFlightServer(null, null,
        null, new HelixFlightServer.Settings("0.0.0.0", 0, null, null, true, HelixFlightSqlProducer.Limits.defaults(),
            SignInGuard.defaults(), SessionTokens.defaults(), "test"), null));
    assertTrue(e.getMessage().contains("TLS"));
  }
}
