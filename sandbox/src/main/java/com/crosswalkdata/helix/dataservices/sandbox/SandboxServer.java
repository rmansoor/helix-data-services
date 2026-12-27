package com.crosswalkdata.helix.dataservices.sandbox;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.EngineSettings;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import com.crosswalkdata.helix.dataservices.flight.Caller;
import com.crosswalkdata.helix.dataservices.flight.HelixFlightServer;
import com.crosswalkdata.helix.dataservices.flight.SessionTokens;
import com.crosswalkdata.helix.dataservices.flight.SignIn;
import com.crosswalkdata.helix.dataservices.flight.SignInGuard;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;

/**
 * A stand-alone Helix Data Services endpoint with the {@link SampleServices}, for testing BI clients (the Apache Arrow
 * Flight SQL ODBC driver, Excel, Power BI) on a machine without a Helix server. TLS only; users and API tokens come
 * from a local file the operator makes (see {@code windows/README.md}); nothing secret is built in or logged.
 *
 * <pre>
 * java -jar helix-data-services-sandbox.jar --cert server.crt --key server.key --credentials sandbox.properties
 *      [--host 127.0.0.1] [--port 32010] [--orders 1000000] [--work folder] [--log-sql true]
 * </pre>
 *
 * The credentials file is a properties file: {@code user.<name>=<password>} and {@code token.<name>=<API token>}.
 * User {@code viewer}, when present, sees only the {@code customers} service; every other user sees everything.
 */
public final class SandboxServer implements AutoCloseable {
  public static final int DEFAULT_PORT = 32010;

  private final SampleServices samples;
  private final QueryEngine engine;
  private final BufferAllocator allocator = new RootAllocator();
  private final HelixFlightServer server;

  public SandboxServer(Path work, long orders, String host, int port, Path cert, Path key, Credentials credentials)
      throws Exception {
    samples = new SampleServices(work, orders);
    engine = new QueryEngine(samples.catalog, samples, EngineSettings.defaults(work.resolve("engine"))
        .withSlots(4).withMemory("1GB", "4GB"));
    server = new HelixFlightServer(engine, samples.catalog, credentials,
        HelixFlightServer.Settings.tls(host, port, cert, key).with(SignInGuard.defaults(), SessionTokens.defaults()),
        allocator).start();
  }

  public int port() {
    return server.port();
  }

  public HelixFlightServer server() {
    return server;
  }

  @Override
  public void close() throws Exception {
    server.close();
    engine.close();
    samples.close();
    allocator.close();
  }

  /** Users and API tokens from the operator's file; compared in constant time. */
  public static final class Credentials implements SignIn {
    private final Map<String, byte[]> passwords = new HashMap<>();
    private final Map<String, String> tokens = new LinkedHashMap<>(); // token -> user

    public static Credentials read(Path file) throws IOException {
      Properties p = new Properties();
      try (Reader r = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
        p.load(r);
      }
      Credentials c = new Credentials();
      for (String k : p.stringPropertyNames()) {
        String v = p.getProperty(k).trim();
        if (v.isEmpty()) continue;
        if (k.startsWith("user.")) c.passwords.put(k.substring(5), v.getBytes(StandardCharsets.UTF_8));
        else if (k.startsWith("token.")) c.tokens.put(v, k.substring(6));
        else throw new IOException("unknown entry '" + k + "' in " + file + "; use user.<name> or token.<name>");
      }
      if (c.passwords.isEmpty() && c.tokens.isEmpty()) throw new IOException(file + " has no users and no tokens");
      return c;
    }

    public static Credentials of(Map<String, String> users, Map<String, String> tokensByUser) {
      Credentials c = new Credentials();
      users.forEach((u, pw) -> c.passwords.put(u, pw.getBytes(StandardCharsets.UTF_8)));
      tokensByUser.forEach((u, t) -> c.tokens.put(t, u));
      return c;
    }

    @Override
    public Optional<Caller> password(String user, String password) {
      byte[] expected = passwords.get(user);
      boolean ok = expected != null
          && MessageDigest.isEqual(expected, password.getBytes(StandardCharsets.UTF_8));
      return ok ? Optional.of(caller(user)) : Optional.empty();
    }

    @Override
    public Optional<Caller> apiToken(String token) {
      String user = null;
      for (Map.Entry<String, String> e : tokens.entrySet()) {
        if (MessageDigest.isEqual(e.getKey().getBytes(StandardCharsets.UTF_8),
            token.getBytes(StandardCharsets.UTF_8))) {
          user = e.getValue();
        }
      }
      return user == null ? Optional.empty() : Optional.of(caller(user));
    }

    static Caller caller(String user) {
      QueryContext all = QueryContext.ALL;
      return user.equals("viewer")
          ? new Caller(user, new QueryContext(all.defaultProject(),
              (ServiceCatalog.Entry e) -> e.definition().name().equals("customers"), "viewer"))
          : new Caller(user, all);
    }

    public int users() {
      return passwords.size();
    }

    public int tokens() {
      return tokens.size();
    }
  }

  public static void main(String[] args) throws Exception {
    if (args.length == 2 && args[0].equals("init")) {
      init(Path.of(args[1]).toAbsolutePath());
      return;
    }
    Map<String, String> a = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      String k = args[i];
      if (!k.startsWith("--") || i + 1 >= args.length) usage("unexpected argument " + k);
      a.put(k.substring(2), args[++i]);
    }
    for (String k : a.keySet()) {
      if (!java.util.Set.of("cert", "key", "credentials", "host", "port", "orders", "work", "log-sql").contains(k)) {
        usage("unknown option --" + k);
      }
    }
    if (!a.containsKey("cert") || !a.containsKey("key") || !a.containsKey("credentials")) {
      usage("--cert, --key and --credentials are required");
    }
    String host = a.getOrDefault("host", "127.0.0.1");
    int port = Integer.parseInt(a.getOrDefault("port", String.valueOf(DEFAULT_PORT)));
    long orders = Long.parseLong(a.getOrDefault("orders", "1000000"));
    Path work = Path.of(a.getOrDefault("work", "sandbox-work")).toAbsolutePath();
    Files.createDirectories(work);
    Credentials credentials = Credentials.read(Path.of(a.get("credentials")));
    if (Boolean.parseBoolean(a.getOrDefault("log-sql", "false"))) logSql();
    long started = System.nanoTime();
    SandboxServer s = new SandboxServer(work, orders, host, port, Path.of(a.get("cert")), Path.of(a.get("key")),
        credentials);
    CountDownLatch stop = new CountDownLatch(1);
    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
      try {
        s.close();
      } catch (Exception ignored) {
        // stopping
      }
      stop.countDown();
    }));
    System.out.printf("Helix Data Services sandbox listening on %s:%d (TLS) after %d ms%n", host, s.port(),
        (System.nanoTime() - started) / 1_000_000);
    System.out.printf("Project main: orders (%,d rows), orders_slow, customers (%,d rows), type_samples (4 rows)%n",
        orders, SampleServices.CUSTOMERS);
    System.out.printf("%d user(s) and %d API token(s) from %s. Press Ctrl+C to stop.%n", credentials.users(),
        credentials.tokens(), a.get("credentials"));
    stop.await();
  }

  /**
   * Makes what a sandbox needs in {@code dir}, on the machine that runs it: a self-signed TLS certificate for
   * localhost and 127.0.0.1 ({@code server.crt}, {@code server.key}, made with the JDK's keytool) and a credentials
   * file with random passwords for {@code analyst} and {@code viewer} and an API token for {@code analyst}. Existing
   * files are kept.
   */
  static void init(Path dir) throws Exception {
    Files.createDirectories(dir);
    Path cert = dir.resolve("server.crt");
    Path key = dir.resolve("server.key");
    if (!Files.exists(cert) || !Files.exists(key)) {
      selfSigned(cert, key);
      System.out.println("made a self-signed certificate for localhost and 127.0.0.1, valid 90 days: " + cert);
    }
    Path creds = dir.resolve("sandbox.properties");
    if (!Files.exists(creds)) {
      String text = "# Helix Data Services sandbox sign-ins, made on this machine. Not for production.\n"
          + "user.analyst=" + secret() + "\n" + "user.viewer=" + secret() + "\n" + "token.analyst=" + secret() + "\n";
      Files.writeString(creds, text, StandardCharsets.UTF_8);
      System.out.println("made sign-ins for analyst and viewer and an API token for analyst: " + creds);
    }
  }

  static String secret() {
    byte[] b = new byte[18];
    new java.security.SecureRandom().nextBytes(b);
    return java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(b);
  }

  /** A self-signed certificate for localhost, as a PEM certificate and a PKCS#8 PEM key. */
  static void selfSigned(Path certPem, Path keyPem) throws Exception {
    Path ks = Files.createTempFile(certPem.getParent(), "sandbox", ".p12");
    Files.delete(ks);
    String pass = secret();
    try {
      Process p = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
          "-genkeypair", "-alias", "sandbox", "-keyalg", "RSA", "-keysize", "2048", "-validity", "90",
          "-dname", "CN=localhost, O=Helix Data Services sandbox", "-ext", "SAN=dns:localhost,ip:127.0.0.1",
          "-keystore", ks.toString(), "-storetype", "PKCS12", "-storepass", pass, "-keypass", pass)
          .redirectErrorStream(true).start();
      String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      if (!p.waitFor(120, java.util.concurrent.TimeUnit.SECONDS) || p.exitValue() != 0) {
        throw new IOException("keytool failed: " + out);
      }
      java.security.KeyStore store = java.security.KeyStore.getInstance("PKCS12");
      try (var in = Files.newInputStream(ks)) {
        store.load(in, pass.toCharArray());
      }
      java.util.Base64.Encoder b64 = java.util.Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII));
      Files.writeString(certPem, "-----BEGIN CERTIFICATE-----\n"
          + b64.encodeToString(store.getCertificate("sandbox").getEncoded()) + "\n-----END CERTIFICATE-----\n");
      Files.writeString(keyPem, "-----BEGIN PRIVATE KEY-----\n"
          + b64.encodeToString(store.getKey("sandbox", pass.toCharArray()).getEncoded())
          + "\n-----END PRIVATE KEY-----\n");
    } finally {
      Files.deleteIfExists(ks);
    }
  }

  private static java.util.logging.Logger sqlLog;

  /** Prints every SQL statement the clients send (no values of parameters, no sign-ins) to standard output. */
  static void logSql() {
    java.util.logging.Logger log = java.util.logging.Logger.getLogger(
        com.crosswalkdata.helix.dataservices.engine.QueryEngine.SQL_LOGGER);
    sqlLog = log; // JUL keeps loggers weakly; the level must not be lost
    log.setLevel(java.util.logging.Level.FINE);
    log.setUseParentHandlers(false);
    log.addHandler(new java.util.logging.Handler() {
      @Override
      public void publish(java.util.logging.LogRecord r) {
        System.out.println(java.time.LocalTime.now().withNano(0) + " "
            + java.text.MessageFormat.format(r.getMessage(), r.getParameters()).replaceAll("\\s+", " "));
        System.out.flush();
      }

      @Override
      public void flush() {
        System.out.flush();
      }

      @Override
      public void close() {
        // nothing to close
      }
    });
  }

  private static void usage(String why) {
    System.err.println(why);
    System.err.println("usage: java -jar helix-data-services-sandbox.jar init <folder>");
    System.err.println("       java -jar helix-data-services-sandbox.jar --cert server.crt --key server.key "
        + "--credentials sandbox.properties [--host 127.0.0.1] [--port " + DEFAULT_PORT + "] [--orders 1000000] "
        + "[--work folder] [--log-sql true]");
    System.exit(2);
  }
}
