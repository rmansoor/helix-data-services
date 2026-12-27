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
}
