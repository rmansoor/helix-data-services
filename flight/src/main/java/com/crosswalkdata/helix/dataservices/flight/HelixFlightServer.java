package com.crosswalkdata.helix.dataservices.flight;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.QueryEngine;
import io.grpc.netty.NettyServerBuilder;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.memory.BufferAllocator;

/**
 * The data services' own Flight SQL listener (design 6.1). TLS is required; plain text is allowed only on a loopback
 * address and only when asked for (tests and local tools).
 *
 * <pre>
 *   try (HelixFlightServer s = new HelixFlightServer(engine, catalog, signIn, settings, allocator).start()) { … }
 * </pre>
 */
public final class HelixFlightServer implements AutoCloseable {

  /**
   * Listener settings.
   *
   * @param host               address to listen on
   * @param port               port; 0 picks a free one
   * @param certificateChain   PEM certificate chain; null only with {@code plaintextOnLoopback}
   * @param privateKey         PEM PKCS#8 private key
   * @param plaintextOnLoopback allow a listener without TLS when {@code host} is a loopback address
   * @param limits             statement and prepared-statement limits
   * @param guard              failed sign-in lockout
   * @param sessions           session tokens issued after a password sign-in
   * @param version            reported in SqlInfo
   */
  public record Settings(String host, int port, Path certificateChain, Path privateKey, boolean plaintextOnLoopback,
                         HelixFlightSqlProducer.Limits limits, SignInGuard guard, SessionTokens sessions,
                         String version) {

    public static Settings tls(String host, int port, Path certificateChain, Path privateKey) {
      return new Settings(host, port, certificateChain, privateKey, false, HelixFlightSqlProducer.Limits.defaults(),
          SignInGuard.defaults(), SessionTokens.defaults(), "1.1");
    }

    public static Settings plaintextLoopback(int port) {
      return new Settings("127.0.0.1", port, null, null, true, HelixFlightSqlProducer.Limits.defaults(),
          SignInGuard.defaults(), SessionTokens.defaults(), "1.1");
    }

    public Settings with(SignInGuard g, SessionTokens s) {
      return new Settings(host, port, certificateChain, privateKey, plaintextOnLoopback, limits, g, s, version);
    }

    public Settings with(HelixFlightSqlProducer.Limits l) {
      return new Settings(host, port, certificateChain, privateKey, plaintextOnLoopback, l, guard, sessions, version);
    }
  }

  private final Settings settings;
  private final HelixFlightSqlProducer producer;
  private final FlightServer server;

  public HelixFlightServer(QueryEngine engine, ServiceCatalog catalog, SignIn signIn, Settings settings,
                           BufferAllocator allocator) throws IOException {
    this.settings = settings;
    boolean tls = settings.certificateChain() != null;
    if (!tls) {
      if (!settings.plaintextOnLoopback() || !InetAddress.getByName(settings.host()).isLoopbackAddress()) {
        throw new IllegalArgumentException("the Flight SQL listener needs a TLS certificate and key; plain text is "
            + "allowed only on a loopback address");
      }
    }
    this.producer = new HelixFlightSqlProducer(engine, catalog, settings.sessions(), allocator, settings.limits(),
        settings.version());
    Location location = tls ? Location.forGrpcTls(settings.host(), settings.port())
        : Location.forGrpcInsecure(settings.host(), settings.port());
    Consumer<NettyServerBuilder> grpc = b -> b.addStreamTracerFactory(new PeerAddress());
    FlightServer.Builder b = FlightServer.builder(allocator, location, producer)
        .middleware(CallMiddleware.KEY, new CallMiddleware.Factory(signIn, settings.guard(), settings.sessions(),
            catalog.projects()))
        .transportHint("grpc.builderConsumer", grpc);
    if (tls) b.useTls(settings.certificateChain().toFile(), settings.privateKey().toFile());
    this.server = b.build();
  }

  public HelixFlightServer start() throws IOException {
    server.start();
    return this;
  }

  public int port() {
    return server.getPort();
  }

  public HelixFlightSqlProducer producer() {
    return producer;
  }

  public Settings settings() {
    return settings;
  }

  @Override
  public void close() throws InterruptedException {
    producer.close();
    server.shutdown();
    if (!server.awaitTermination(5, TimeUnit.SECONDS)) server.close();
  }
}
