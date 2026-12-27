package com.crosswalkdata.helix.dataservices.flight;

import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerStreamTracer;
import java.net.InetSocketAddress;
import java.net.SocketAddress;

/**
 * Hands the client's network address to the sign-in check, which Flight's middleware cannot otherwise see. A gRPC
 * stream tracer runs before any interceptor or middleware: it drops any value a client sent under the internal header
 * and writes the address the connection really comes from.
 */
final class PeerAddress extends ServerStreamTracer.Factory {
  static final String HEADER = "helix-internal-peer-address";
  private static final Metadata.Key<String> KEY = Metadata.Key.of(HEADER, Metadata.ASCII_STRING_MARSHALLER);

  @Override
  public ServerStreamTracer newServerStreamTracer(String fullMethodName, Metadata headers) {
    headers.discardAll(KEY); // never trust a client's value
    return new ServerStreamTracer() {
      @Override
      public void serverCallStarted(ServerCallInfo<?, ?> info) {
        SocketAddress a = info.getAttributes().get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR);
        headers.put(KEY, a instanceof InetSocketAddress i ? i.getAddress().getHostAddress() : String.valueOf(a));
      }
    };
  }
}
