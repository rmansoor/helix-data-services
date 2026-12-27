package com.crosswalkdata.helix.dataservices.flight;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.EngineSettings;
import com.crosswalkdata.helix.dataservices.engine.Fixture;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import com.crosswalkdata.helix.dataservices.engine.ServiceScan;
import com.crosswalkdata.helix.dataservices.engine.ServiceSources;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;

/**
 * A running endpoint over the engine's test services, with throwaway credentials made at test time: users
 * {@code analyst} (sees everything) and {@code viewer} (sees only {@code customers}), one API token for
 * {@code analyst}, and a self-signed TLS certificate generated with the JDK's keytool. Nothing secret is committed.
 */
public final class FlightTestSupport implements AutoCloseable {
  public static final SecureRandom RANDOM = new SecureRandom();

  public final Path dir;
  public final Fixture fx;
  public final QueryEngine engine;
  public final BufferAllocator allocator = new RootAllocator();
  public final HelixFlightServer server;
  public final Map<String, String> passwords;
  public final String apiToken;
  public final Path certificate;
  public final Path privateKey;
  public final List<ServiceScan> scans = new CopyOnWriteArrayList<>();

  public FlightTestSupport(String name, long orderRows, boolean tls, SignInGuard guard, SessionTokens sessions)
      throws Exception {
    this(name, orderRows, tls, guard, sessions, HelixFlightSqlProducer.Limits.defaults());
  }

  public FlightTestSupport(String name, long orderRows, boolean tls, SignInGuard guard, SessionTokens sessions,
                           HelixFlightSqlProducer.Limits limits) throws Exception {
    dir = Fixture.work("flight-" + name);
    deleteTree(dir);
    Files.createDirectories(dir);
    fx = new Fixture(dir, orderRows);
    ServiceSources recording = (entry, request, alloc) -> {
      ServiceScan s = fx.sources.open(entry, request, alloc);
      scans.add(s);
      return s;
    };
    engine = new QueryEngine(fx.catalog, recording, EngineSettings.defaults(dir.resolve("work")).withSlots(4)
        .withMemory("256MB", "1GB"));
    passwords = Map.of("analyst", secret(), "viewer", secret());
    apiToken = secret();
    SignIn signIn = new SignIn() {
      @Override
      public Optional<Caller> password(String user, String password) {
        String expected = passwords.get(user);
        return expected != null && expected.equals(password) ? Optional.of(caller(user)) : Optional.empty();
      }

      @Override
      public Optional<Caller> apiToken(String token) {
        return apiToken.equals(token) ? Optional.of(caller("analyst")) : Optional.empty();
      }
    };
    int port = freePort();
    HelixFlightServer.Settings settings;
    if (tls) {
      Path[] pem = selfSigned(dir.resolve("tls"));
      certificate = pem[0];
      privateKey = pem[1];
      settings = HelixFlightServer.Settings.tls("127.0.0.1", port, certificate, privateKey);
    } else {
      certificate = null;
      privateKey = null;
      settings = HelixFlightServer.Settings.plaintextLoopback(port);
    }
    server = new HelixFlightServer(engine, fx.catalog, signIn, settings.with(guard, sessions).with(limits), allocator)
        .start();
  }

  static Caller caller(String user) {
    QueryContext all = QueryContext.ALL;
    return user.equals("viewer")
        ? new Caller(user, new QueryContext(all.defaultProject(),
            (ServiceCatalog.Entry e) -> e.definition().name().equals("customers"), "viewer"))
        : new Caller(user, all);
  }

  public int port() {
    return server.port();
  }

  String jdbcUrl(String user, String extra) {
    String base = "jdbc:arrow-flight-sql://127.0.0.1:" + port() + "/?user=" + user + "&password="
        + passwords.get(user);
    return certificate != null
        ? base + "&useEncryption=true&useSystemTrustStore=false&tlsRootCerts=" + certificate + extra
        : base + "&useEncryption=false" + extra;
  }

  public static String secret() {
    byte[] b = new byte[18];
    RANDOM.nextBytes(b);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(b);
  }

  /** A free port in 7740–7799 (the lane's test range). */
  static int freePort() throws IOException {
    for (int p = 7740 + RANDOM.nextInt(20); p < 7800; p++) {
      try (ServerSocket s = new ServerSocket(p, 1, InetAddress.getLoopbackAddress())) {
        s.setReuseAddress(true);
        return p;
      } catch (IOException busy) {
        // next
      }
    }
    throw new IOException("no free port in 7740-7799");
  }

  /** A self-signed certificate for localhost made with keytool, as PEM chain and PKCS#8 key files. */
  static Path[] selfSigned(Path dir) throws Exception {
    Files.createDirectories(dir);
    Path ks = dir.resolve("test.p12");
    String pass = secret();
    Process p = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
        "-genkeypair", "-alias", "hds", "-keyalg", "RSA", "-keysize", "2048", "-validity", "2",
        "-dname", "CN=localhost", "-ext", "SAN=dns:localhost,ip:127.0.0.1",
        "-keystore", ks.toString(), "-storetype", "PKCS12", "-storepass", pass, "-keypass", pass)
        .redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    if (!p.waitFor(60, TimeUnit.SECONDS) || p.exitValue() != 0) throw new IOException("keytool failed: " + out);
    KeyStore store = KeyStore.getInstance("PKCS12");
    try (var in = Files.newInputStream(ks)) {
      store.load(in, pass.toCharArray());
    }
    Certificate cert = store.getCertificate("hds");
    var key = store.getKey("hds", pass.toCharArray());
    Base64.Encoder b64 = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII));
    Path certPem = dir.resolve("server.crt");
    Path keyPem = dir.resolve("server.key");
    Files.writeString(certPem, "-----BEGIN CERTIFICATE-----\n" + b64.encodeToString(cert.getEncoded())
        + "\n-----END CERTIFICATE-----\n");
    Files.writeString(keyPem, "-----BEGIN PRIVATE KEY-----\n" + b64.encodeToString(key.getEncoded())
        + "\n-----END PRIVATE KEY-----\n");
    Files.delete(ks);
    return new Path[] {certPem, keyPem};
  }

  static void deleteTree(Path p) throws IOException {
    if (!Files.exists(p)) return;
    try (var walk = Files.walk(p)) {
      for (Path q : walk.sorted(java.util.Comparator.reverseOrder()).toList()) Files.deleteIfExists(q);
    }
  }

  /** Waits for a condition (cancel and cleanup happen on other threads). */
  public static boolean eventually(java.util.function.BooleanSupplier c, Duration max) throws InterruptedException {
    long end = System.nanoTime() + max.toNanos();
    while (System.nanoTime() < end) {
      if (c.getAsBoolean()) return true;
      Thread.sleep(10);
    }
    return c.getAsBoolean();
  }

  @Override
  public void close() throws Exception {
    server.close();
    engine.close();
    allocator.close();
    deleteTree(dir); // certificates and keys included
  }
}
