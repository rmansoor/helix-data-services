package com.crosswalkdata.helix.jdbc;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Struct;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.CallOptions;
import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.HeaderCallOption;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.auth2.BearerCredentialWriter;
import org.apache.arrow.flight.grpc.CredentialCallOption;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;

/**
 * A signed-in connection to Helix Data Services: one gRPC channel, one session. Read-only, auto-commit, no
 * transactions. The schema is the project that unqualified service names refer to.
 */
final class HelixConnection implements Connection {

  static final String ACTION_PING = "helix.ping";
  static final String ACTION_SIGN_OUT = "helix.sign-out";
  /** How long sign-in, metadata calls and sign-out may take. */
  static final Duration CALL_TIMEOUT = Duration.ofSeconds(60);

  final HelixUrl url;
  final BufferAllocator allocator;
  final FlightClient client;
  final FlightSqlClient sql;
  private final CallOption auth;
  private final boolean session;
  private volatile String project;
  private final long defaultMaxRows;
  private final int defaultQueryTimeout;
  private final Set<HelixStatement> statements = ConcurrentHashMap.newKeySet();
  private volatile boolean closed;
  private volatile HelixDatabaseMetaData metaData;

  private HelixConnection(HelixUrl url, BufferAllocator allocator, FlightClient client, CallOption auth,
                          boolean session) {
    this.url = url;
    this.allocator = allocator;
    this.client = client;
    this.sql = new FlightSqlClient(client);
    this.auth = auth;
    this.session = session;
    this.project = url.option("project");
    this.defaultMaxRows = url.longOption("maxRows");
    this.defaultQueryTimeout = (int) Math.min(Integer.MAX_VALUE, url.longOption("queryTimeout"));
  }

  static HelixConnection open(HelixUrl url) throws SQLException {
    BufferAllocator allocator = new RootAllocator();
    FlightClient client = null;
    try {
      Location location = url.tls() ? Location.forGrpcTls(url.host(), url.port())
          : Location.forGrpcInsecure(url.host(), url.port());
      FlightClient.Builder b = FlightClient.builder(allocator, location);
      InputStream trust = trustedCertificates(url);
      if (trust != null) b.trustedCertificates(trust);
      client = b.build();
      CallOption auth;
      boolean session;
      String user = url.option("user");
      if (user != null) {
        String password = url.options().getOrDefault("password", "");
        auth = client.authenticateBasicToken(user, password).orElseThrow(() -> new SQLException(
            "the server signed in " + user + " but sent no session token", "28000"));
        session = true;
      } else {
        auth = new CredentialCallOption(new BearerCredentialWriter(url.option("token")));
        session = false;
      }
      HelixConnection c = new HelixConnection(url, allocator, client, auth, session);
      c.ping(CALL_TIMEOUT); // checks the token and the project now, not at the first query
      return c;
    } catch (FlightRuntimeException e) {
      close(client, allocator);
      throw Errors.of(e);
    } catch (SQLException e) {
      close(client, allocator);
      throw e;
    } catch (Exception e) {
      close(client, allocator);
      throw new SQLException("can't connect to " + url.display() + ": " + e.getMessage(), "08001", e);
    }
  }

  private static void close(FlightClient client, BufferAllocator allocator) {
    try {
      if (client != null) client.close();
    } catch (Exception ignored) {
      // closing after a failure
    }
    allocator.close();
  }

  /** The certificate authority to trust: a PEM file, or the certificates of a trust store; null for the JVM's own. */
  static InputStream trustedCertificates(HelixUrl url) throws Exception {
    String pem = url.option("tlsRootCerts");
    if (pem != null) return new ByteArrayInputStream(Files.readAllBytes(Path.of(pem)));
    String store = url.option("trustStore");
    if (store == null) return null;
    KeyStore ks = KeyStore.getInstance(store.toLowerCase().endsWith(".jks") ? "JKS" : "PKCS12");
    String pass = url.option("trustStorePassword");
    try (InputStream in = Files.newInputStream(Path.of(store))) {
      ks.load(in, pass == null ? null : pass.toCharArray());
    }
    StringBuilder out = new StringBuilder();
    Base64.Encoder b64 = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII));
    for (Enumeration<String> e = ks.aliases(); e.hasMoreElements(); ) {
      Certificate c = ks.getCertificate(e.nextElement());
      if (c != null) {
        out.append("-----BEGIN CERTIFICATE-----\n").append(b64.encodeToString(c.getEncoded()))
            .append("\n-----END CERTIFICATE-----\n");
      }
    }
    if (out.isEmpty()) throw new SQLException("the trust store " + store + " holds no certificate", "08001");
    return new ByteArrayInputStream(out.toString().getBytes(StandardCharsets.US_ASCII));
  }

  // ------------------------------------------------------------------ calls

  /**
   * The options of one call: the sign-in, the project, the row limit (0: none) and the time left (null: no deadline).
   * The deadline is a gRPC deadline, so the server stops the query when it passes.
   */
  CallOption[] options(Duration timeLeft, long maxRows) {
    List<CallOption> o = new ArrayList<>(3);
    o.add(auth);
    FlightCallHeaders h = new FlightCallHeaders();
    String p = project;
    if (p != null) h.insert("project", p);
    if (maxRows > 0) h.insert("max-rows", Long.toString(maxRows));
    if (!h.keys().isEmpty()) o.add(new HeaderCallOption(h));
    if (timeLeft != null) o.add(CallOptions.timeout(Math.max(1, timeLeft.toMillis()), TimeUnit.MILLISECONDS));
    return o.toArray(new CallOption[0]);
  }

  CallOption[] metadataOptions() {
    return options(CALL_TIMEOUT, 0);
  }

  void ping(Duration timeout) {
    var results = client.doAction(new Action(ACTION_PING), options(timeout, 0));
    while (results.hasNext()) results.next();
  }

  long defaultMaxRows() {
    return defaultMaxRows;
  }

  int defaultQueryTimeout() {
    return defaultQueryTimeout;
  }

  String project() {
    return project;
  }

  boolean signedInWithPassword() {
    return session;
  }

  void checkOpen() throws SQLException {
    if (closed) throw Errors.closed("connection");
  }

  void forget(HelixStatement s) {
    statements.remove(s);
  }

  private <T extends HelixStatement> T track(T s) {
    statements.add(s);
    return s;
  }

  // ------------------------------------------------------------------ statements

  @Override
  public Statement createStatement() throws SQLException {
    checkOpen();
    return track(new HelixStatement(this));
  }

  @Override
  public PreparedStatement prepareStatement(String query) throws SQLException {
    checkOpen();
    return track(new HelixPreparedStatement(this, query));
  }

  @Override
  public Statement createStatement(int type, int concurrency) throws SQLException {
    checkCursor(type, concurrency, ResultSet.CLOSE_CURSORS_AT_COMMIT);
    return createStatement();
  }

  @Override
  public Statement createStatement(int type, int concurrency, int holdability) throws SQLException {
    checkCursor(type, concurrency, holdability);
    return createStatement();
  }

  @Override
  public PreparedStatement prepareStatement(String query, int type, int concurrency) throws SQLException {
    checkCursor(type, concurrency, ResultSet.CLOSE_CURSORS_AT_COMMIT);
    return prepareStatement(query);
  }

  @Override
  public PreparedStatement prepareStatement(String query, int type, int concurrency, int holdability)
      throws SQLException {
    checkCursor(type, concurrency, holdability);
    return prepareStatement(query);
  }

  @Override
  public PreparedStatement prepareStatement(String query, int autoGeneratedKeys) throws SQLException {
    if (autoGeneratedKeys != Statement.NO_GENERATED_KEYS) throw Errors.unsupported("generated keys");
    return prepareStatement(query);
  }

  @Override
  public PreparedStatement prepareStatement(String query, int[] columnIndexes) throws SQLException {
    throw Errors.unsupported("generated keys");
  }

  @Override
  public PreparedStatement prepareStatement(String query, String[] columnNames) throws SQLException {
    throw Errors.unsupported("generated keys");
  }

  private void checkCursor(int type, int concurrency, int holdability) throws SQLException {
    checkOpen();
    if (type != ResultSet.TYPE_FORWARD_ONLY) throw Errors.unsupported("a scrollable result");
    if (concurrency != ResultSet.CONCUR_READ_ONLY) throw Errors.unsupported("an updatable result");
    if (holdability != ResultSet.CLOSE_CURSORS_AT_COMMIT && holdability != ResultSet.HOLD_CURSORS_OVER_COMMIT) {
      throw new SQLException("unknown holdability " + holdability, "HY092");
    }
  }

  @Override
  public CallableStatement prepareCall(String sql) throws SQLException {
    throw Errors.unsupported("stored procedures");
  }

  @Override
  public CallableStatement prepareCall(String sql, int type, int concurrency) throws SQLException {
    throw Errors.unsupported("stored procedures");
  }

  @Override
  public CallableStatement prepareCall(String sql, int type, int concurrency, int holdability) throws SQLException {
    throw Errors.unsupported("stored procedures");
  }

  @Override
  public String nativeSQL(String sql) throws SQLException {
    checkOpen();
    return sql; // the server never edits SQL text
  }

  @Override
  public DatabaseMetaData getMetaData() throws SQLException {
    checkOpen();
    HelixDatabaseMetaData m = metaData;
    if (m == null) metaData = m = new HelixDatabaseMetaData(this);
    return m.proxy();
  }

  // ------------------------------------------------------------------ transactions: none; read-only

  @Override
  public void setAutoCommit(boolean autoCommit) throws SQLException {
    checkOpen();
    // Nothing is ever written, so there is nothing to commit either way: accepted, as tools set it.
  }

  @Override
  public boolean getAutoCommit() throws SQLException {
    checkOpen();
    return true;
  }

  @Override
  public void commit() throws SQLException {
    checkOpen(); // nothing to commit
  }

  @Override
  public void rollback() throws SQLException {
    checkOpen(); // nothing to roll back
  }

  @Override
  public void setReadOnly(boolean readOnly) throws SQLException {
    checkOpen();
    // always read-only; asking for read-write isn't an error until something writes
  }

  @Override
  public boolean isReadOnly() throws SQLException {
    checkOpen();
    return true;
  }

  @Override
  public void setTransactionIsolation(int level) throws SQLException {
    checkOpen();
    if (level != Connection.TRANSACTION_NONE) throw Errors.unsupported("transactions");
  }

  @Override
  public int getTransactionIsolation() throws SQLException {
    checkOpen();
    return Connection.TRANSACTION_NONE;
  }

  @Override
  public Savepoint setSavepoint() throws SQLException {
    throw Errors.unsupported("savepoints");
  }

  @Override
  public Savepoint setSavepoint(String name) throws SQLException {
    throw Errors.unsupported("savepoints");
  }

  @Override
  public void rollback(Savepoint savepoint) throws SQLException {
    throw Errors.unsupported("savepoints");
  }

  @Override
  public void releaseSavepoint(Savepoint savepoint) throws SQLException {
    throw Errors.unsupported("savepoints");
  }

  @Override
  public void setHoldability(int holdability) throws SQLException {
    checkCursor(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY, holdability);
  }

  @Override
  public int getHoldability() throws SQLException {
    checkOpen();
    return ResultSet.CLOSE_CURSORS_AT_COMMIT;
  }

  // ------------------------------------------------------------------ catalog and schema (project)

  @Override
  public void setCatalog(String catalog) throws SQLException {
    checkOpen(); // one catalog: JDBC lets a driver ignore this
  }

  @Override
  public String getCatalog() throws SQLException {
    getMetaData();
    return metaData.catalogName();
  }

  /** The project that unqualified service names refer to; checked by the server at once. */
  @Override
  public void setSchema(String schema) throws SQLException {
    checkOpen();
    String before = project;
    project = schema == null || schema.isEmpty() ? null : schema;
    try {
      ping(CALL_TIMEOUT);
    } catch (FlightRuntimeException e) {
      project = before;
      throw Errors.of(e);
    }
  }

  @Override
  public String getSchema() throws SQLException {
    checkOpen();
    return project;
  }

  // ------------------------------------------------------------------ life

  @Override
  public boolean isValid(int timeout) throws SQLException {
    if (timeout < 0) throw new SQLException("timeout can't be negative", "HY092");
    if (closed) return false;
    try {
      ping(timeout == 0 ? CALL_TIMEOUT : Duration.ofSeconds(timeout));
      return true;
    } catch (RuntimeException e) {
      return false;
    }
  }

  @Override
  public void close() throws SQLException {
    if (closed) return;
    closed = true;
    for (HelixStatement s : List.copyOf(statements)) {
      try {
        s.close();
      } catch (SQLException ignored) {
        // closing everything
      }
    }
    if (session) {
      try { // ends the session token on the server at once, not when it expires
        var r = client.doAction(new Action(ACTION_SIGN_OUT), options(Duration.ofSeconds(5), 0));
        while (r.hasNext()) r.next();
      } catch (RuntimeException ignored) {
        // the session expires on its own
      }
    }
    try {
      sql.close();
    } catch (Exception ignored) {
      // closes the client too
    }
    try {
      client.close();
    } catch (Exception ignored) {
      // already closed
    }
    allocator.close();
  }

  @Override
  public void abort(Executor executor) throws SQLException {
    if (executor == null) throw new SQLException("no executor", "HY009");
    if (closed) return;
    for (HelixStatement s : List.copyOf(statements)) {
      try {
        s.cancel();
      } catch (SQLException ignored) {
        // aborting
      }
    }
    executor.execute(() -> {
      try {
        close();
      } catch (SQLException ignored) {
        // aborting
      }
    });
  }

  @Override
  public boolean isClosed() {
    return closed;
  }

  @Override
  public void setNetworkTimeout(Executor executor, int milliseconds) throws SQLException {
    throw Errors.unsupported("a network timeout (use the query timeout)");
  }

  @Override
  public int getNetworkTimeout() throws SQLException {
    checkOpen();
    return 0;
  }

  // ------------------------------------------------------------------ the rest of JDBC

  @Override
  public SQLWarning getWarnings() throws SQLException {
    checkOpen();
    return null;
  }

  @Override
  public void clearWarnings() throws SQLException {
    checkOpen();
  }

  @Override
  public Map<String, Class<?>> getTypeMap() throws SQLException {
    checkOpen();
    return Collections.emptyMap();
  }

  @Override
  public void setTypeMap(Map<String, Class<?>> map) throws SQLException {
    throw Errors.unsupported("user-defined types");
  }

  @Override
  public Clob createClob() throws SQLException {
    throw Errors.unsupported("CLOB values");
  }

  @Override
  public Blob createBlob() throws SQLException {
    throw Errors.unsupported("BLOB values");
  }

  @Override
  public NClob createNClob() throws SQLException {
    throw Errors.unsupported("NCLOB values");
  }

  @Override
  public SQLXML createSQLXML() throws SQLException {
    throw Errors.unsupported("XML values");
  }

  @Override
  public Array createArrayOf(String typeName, Object[] elements) throws SQLException {
    throw Errors.unsupported("array values");
  }

  @Override
  public Struct createStruct(String typeName, Object[] attributes) throws SQLException {
    throw Errors.unsupported("structured values");
  }

  @Override
  public void setClientInfo(String name, String value) throws SQLClientInfoException {
    // No client info properties (DatabaseMetaData.getClientInfoProperties is empty); JDBC asks to ignore them.
  }

  @Override
  public void setClientInfo(Properties properties) throws SQLClientInfoException {
    // as above
  }

  @Override
  public String getClientInfo(String name) throws SQLException {
    checkOpen();
    return null;
  }

  @Override
  public Properties getClientInfo() throws SQLException {
    checkOpen();
    return new Properties();
  }

  @Override
  public <T> T unwrap(Class<T> iface) throws SQLException {
    if (iface.isInstance(this)) return iface.cast(this);
    throw new SQLException("not a wrapper for " + iface.getName(), "HY000");
  }

  @Override
  public boolean isWrapperFor(Class<?> iface) {
    return iface.isInstance(this);
  }
}
