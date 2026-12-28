package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.flight.Caller;
import com.crosswalkdata.helix.dataservices.flight.SignIn;
import java.util.Optional;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Sign-in with the Helix server's own users: the same user store (repository, LDAP or JDBC), the same lock-outs, and
 * the same API tokens as the server's REST API.
 * <ul>
 *   <li>User name and password: checked by the server. The password may be one of the user's API tokens, as with
 *   the REST API.</li>
 *   <li>A bearer API token alone ({@code hlx_...}): its owner is looked up, then the pair is checked by the server as
 *   above, so expiry, revocation, identity binding and disabled users are handled in one place.</li>
 *   <li>Tokens limited to some uses (scoped) are refused: no scope covers queries.</li>
 *   <li>The user must also hold "Query data services" ({@link PlatformAccess}).</li>
 * </ul>
 * Neither the password nor the token is ever logged.
 */
final class PlatformSignIn implements SignIn {

  /** A sign-in to the SQL endpoint the plugin refused (CWDI-498). */
  static final String ACCESS = "data-service-access";

  private static final Logger LOG = Logger.getLogger(PlatformSignIn.class.getName());

  private final HelixServer server;
  private final PlatformAccess access;

  PlatformSignIn(HelixServer server, PlatformAccess access) {
    this.server = server;
    this.access = access;
  }

  @Override
  public Optional<Caller> password(String user, String password) {
    return password(user, password, "unknown");
  }

  @Override
  public Optional<Caller> password(String user, String password, String address) {
    if (user == null || user.isBlank() || password == null || password.isEmpty()) return Optional.empty();
    Optional<HelixServer.SignedIn> signedIn;
    try {
      signedIn = server.signIn(user, password, address);
    } catch (RuntimeException e) {
      LOG.log(Level.WARNING, "Data services sign-in check failed: {0}", e.getClass().getName());
      return Optional.empty();
    }
    if (signedIn.isEmpty()) {
      // like the server's own sign-in refusals: the name as typed, never the password
      server.audit(ACCESS, HelixServer.AuditOutcome.REFUSED, user, "data services",
          "sign-in from " + address + " refused: wrong name or password");
      return Optional.empty();
    }
    HelixServer.SignedIn s = signedIn.get();
    if (s.scoped()) {
      LOG.log(Level.WARNING, "Data services sign-in refused for ''{0}'' from {1}: the API token is limited to other "
          + "uses", new Object[] {s.user(), address});
      server.audit(ACCESS, HelixServer.AuditOutcome.REFUSED, s.user(), "data services",
          "sign-in from " + address + " refused: the API token is limited to other uses");
      return Optional.empty();
    }
    if (!access.mayQuery(s.user())) {
      LOG.log(Level.WARNING, "Data services sign-in refused for ''{0}'' from {1}: no \"Query data services\" "
          + "permission", new Object[] {s.user(), address});
      server.audit(ACCESS, HelixServer.AuditOutcome.REFUSED, s.user(), "data services",
          "sign-in from " + address + " refused: no Query data services permission");
      return Optional.empty();
    }
    return Optional.of(new Caller(s.user(), access.context(s.user())));
  }

  @Override
  public Optional<Caller> apiToken(String token) {
    return apiToken(token, "unknown");
  }

  @Override
  public Optional<Caller> apiToken(String token, String address) {
    if (token == null || token.isEmpty()) return Optional.empty();
    Optional<String> owner;
    try {
      owner = server.tokenOwner(token);
    } catch (RuntimeException e) {
      LOG.log(Level.WARNING, "Data services API token lookup failed: {0}", e.getClass().getName());
      return Optional.empty();
    }
    return owner.flatMap(user -> password(user, token, address));
  }
}
