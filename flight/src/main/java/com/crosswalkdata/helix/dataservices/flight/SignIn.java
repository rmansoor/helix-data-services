package com.crosswalkdata.helix.dataservices.flight;

import java.util.Optional;

/**
 * How the endpoint checks credentials. The server plugin implements it over Helix security (users, roles, API
 * tokens); tests use a fixed list. Implementations must not log the password or the token.
 */
public interface SignIn {

  /** A user name and password from the Flight handshake; empty when they do not match. */
  Optional<Caller> password(String user, String password);

  /** A Helix API token sent as a bearer token; empty when it is unknown, revoked or expired. */
  Optional<Caller> apiToken(String token);

  /**
   * As {@link #password(String, String)}, with the client's network address, for sign-in checks that limit failures
   * per address (the Helix server's own lock-outs). The default ignores the address.
   */
  default Optional<Caller> password(String user, String password, String address) {
    return password(user, password);
  }

  /** As {@link #apiToken(String)}, with the client's network address. The default ignores the address. */
  default Optional<Caller> apiToken(String token, String address) {
    return apiToken(token);
  }
}
