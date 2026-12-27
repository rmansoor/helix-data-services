package com.crosswalkdata.helix.dataservices.flight;

import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import org.apache.arrow.flight.CallHeaders;
import org.apache.arrow.flight.CallInfo;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightServerMiddleware;
import org.apache.arrow.flight.RequestContext;

/**
 * Runs first on every call: checks the connection options and signs the caller in (design 5.1).
 *
 * <ul>
 *   <li>{@code Authorization: Basic} (the Flight handshake, user/password): checked against Helix users behind the
 *       {@link SignInGuard}; on success the response carries {@code Authorization: Bearer <session token>}, which the
 *       client sends from then on.</li>
 *   <li>{@code Authorization: Bearer hds.…}: a session token from an earlier sign-in.</li>
 *   <li>{@code Authorization: Bearer <anything else>}: a Helix API token (also behind the guard).</li>
 * </ul>
 *
 * Nothing else happens on connect: no test query and no pipeline load. Passwords and tokens are never logged.
 */
public final class CallMiddleware implements FlightServerMiddleware {
  public static final Key<CallMiddleware> KEY = Key.of("helix-call");
  private static final System.Logger LOG = System.getLogger("com.crosswalkdata.helix.dataservices.flight.signin");

  /** Connection options a client may send (as URL properties the Flight SQL JDBC driver forwards, or call headers). */
  public static final Set<String> OPTIONS = Set.of("project", "max-rows");
  /** Headers the gRPC and HTTP/2 layers and the common clients send; never treated as options. */
  private static final Set<String> TRANSPORT = Set.of("user-agent", "content-type", "te", "authorization",
      "accept-encoding", "content-encoding", "traceparent", "tracestate", "baggage", "x-request-id", "cookie");
  /**
   * Settings of the clients themselves that some drivers forward as call headers; they mean nothing to the server and
   * are ignored rather than refused. The Apache Arrow Flight SQL ODBC driver (27.0) sends every connection-string
   * key it doesn't know itself as a header, including its own {@code chunkBufferCapacity} (CWDI-505).
   */
  static final Set<String> CLIENT_SETTINGS = Set.of("chunkbuffercapacity");

  private final Caller caller;
  private final String sessionToken;
  private final String issuedToken;
  private final long maxRows;

  private CallMiddleware(Caller caller, String sessionToken, String issuedToken, long maxRows) {
    this.caller = caller;
    this.sessionToken = sessionToken;
    this.issuedToken = issuedToken;
    this.maxRows = maxRows;
  }

  /** The signed-in caller, with the connection's default project applied. */
  public Caller caller() {
    return caller;
  }

  /** The session token this call used, or null (API token or a fresh sign-in). */
  String sessionToken() {
    return sessionToken != null ? sessionToken : issuedToken;
  }

  /** Rows a result may return (the client's max rows); 0 for no limit. */
  public long maxRows() {
    return maxRows;
  }

  @Override
  public void onBeforeSendingHeaders(CallHeaders outgoing) {
    if (issuedToken != null) outgoing.insert("authorization", "Bearer " + issuedToken);
  }

  @Override
  public void onCallCompleted(CallStatus status) {
  }

  @Override
  public void onCallErrored(Throwable err) {
  }

  /** Creates the per-call middleware; throws a Flight error to refuse the call. */
  public static final class Factory implements FlightServerMiddleware.Factory<CallMiddleware> {
    private final SignIn signIn;
    private final SignInGuard guard;
    private final SessionTokens sessions;
    private final ProjectList projects;

    public Factory(SignIn signIn, SignInGuard guard, SessionTokens sessions, ProjectList projects) {
      this.signIn = signIn;
      this.guard = guard;
      this.sessions = sessions;
      this.projects = projects;
    }

    @Override
    public CallMiddleware onCallStarted(CallInfo info, CallHeaders headers, RequestContext context) {
      String project = null;
      long maxRows = 0;
      String peer = headers.get(PeerAddress.HEADER);
      String address = peer == null ? "unknown" : peer;
      for (String name : headers.keys()) {
        String n = name.toLowerCase(Locale.ROOT);
        if (n.equals(PeerAddress.HEADER) || n.startsWith(":") || n.startsWith("grpc-") || TRANSPORT.contains(n) || n.endsWith("-bin")
            || CLIENT_SETTINGS.contains(n)) {
          continue;
        }
        switch (n) {
          case "project" -> project = headers.get(name);
          case "max-rows" -> maxRows = parseMaxRows(headers.get(name));
          default -> throw FlightErrors.error(CallStatus.INVALID_ARGUMENT, "HDS-OPTION", "unknown connection option '"
              + printable(name) + "'; the options are " + String.join(", ", OPTIONS.stream().sorted().toList()));
        }
      }
      String auth = headers.get("authorization");
      Caller caller;
      String sessionToken = null;
      String issued = null;
      if (auth != null && auth.regionMatches(true, 0, "Basic ", 0, 6)) {
        caller = password(auth.substring(6).trim(), address);
        try {
          issued = sessions.issue(caller);
        } catch (IllegalStateException e) {
          throw FlightErrors.error(CallStatus.RESOURCE_EXHAUSTED, "HDS-BUSY", "too many open sessions; try again later");
        }
      } else if (auth != null && auth.regionMatches(true, 0, "Bearer ", 0, 7)) {
        String token = auth.substring(7).trim();
        if (SessionTokens.looksLikeSessionToken(token)) {
          caller = sessions.use(token).map(SessionTokens.Session::caller).orElseThrow(() -> FlightErrors.error(
              CallStatus.UNAUTHENTICATED, "HDS-SESSION-ENDED", "the session has ended (signed out or expired); "
                  + "sign in again"));
          sessionToken = token;
        } else {
          caller = apiToken(token, address);
        }
      } else {
        throw FlightErrors.error(CallStatus.UNAUTHENTICATED, "HDS-SIGNIN",
            "sign in with a user name and password or a Helix API token");
      }
      if (project != null) {
        String found = projects.find(project);
        if (found == null) {
          throw FlightErrors.error(CallStatus.INVALID_ARGUMENT, "HDS-OPTION", "there is no project '"
              + printable(project) + "'");
        }
        QueryContext c = caller.context();
        caller = new Caller(caller.user(), new QueryContext(found, c.visible(), c.visibilityKey()));
      }
      return new CallMiddleware(caller, sessionToken, issued, maxRows);
    }

    private Caller password(String encoded, String address) {
      String decoded;
      try {
        decoded = new String(Base64.getDecoder().decode(encoded), StandardCharsets.UTF_8);
      } catch (IllegalArgumentException e) {
        throw FlightErrors.error(CallStatus.UNAUTHENTICATED, "HDS-SIGNIN", "the sign-in header is not valid");
      }
      int colon = decoded.indexOf(':');
      String user = colon < 0 ? decoded : decoded.substring(0, colon);
      String password = colon < 0 ? "" : decoded.substring(colon + 1);
      blockedCheck(address);
      if (guard.isUserBlocked(address, user)) {
        LOG.log(Level.WARNING, "Data services sign-in refused: user ''{0}'' is locked out at {1} after repeated "
            + "failures", printable(user), address);
        throw FlightErrors.error(CallStatus.UNAUTHENTICATED, "HDS-SIGNIN-LOCKED", "too many failed sign-ins for this "
            + "user from this address; try again later or ask an administrator to unlock it");
      }
      Optional<Caller> c = user.isEmpty() ? Optional.empty() : signIn.password(user, password, address);
      if (c.isEmpty()) {
        guard.failed(address, user);
        LOG.log(Level.WARNING, "Data services sign-in failed for user ''{0}'' from {1} ({2} of {3} allowed failures "
            + "for the address, {4} for the user)", printable(user), address, guard.failures(address),
            guard.maxFailures(), guard.failures(address, user));
        throw FlightErrors.error(CallStatus.UNAUTHENTICATED, "HDS-SIGNIN", "wrong user name or password");
      }
      guard.succeeded(address, user);
      return c.get();
    }

    private Caller apiToken(String token, String address) {
      blockedCheck(address);
      Optional<Caller> c = token.isEmpty() ? Optional.empty() : signIn.apiToken(token, address);
      if (c.isEmpty()) {
        guard.failed(address);
        LOG.log(Level.WARNING, "Data services API token rejected from {0} ({1} of {2} allowed failures)", address,
            guard.failures(address), guard.maxFailures());
        throw FlightErrors.error(CallStatus.UNAUTHENTICATED, "HDS-SIGNIN", "the API token is not valid");
      }
      guard.succeeded(address);
      return c.get();
    }

    private void blockedCheck(String address) {
      if (guard.isBlocked(address)) {
        LOG.log(Level.WARNING, "Data services sign-in refused: {0} is locked out after repeated failures", address);
        throw FlightErrors.error(CallStatus.UNAUTHENTICATED, "HDS-SIGNIN-LOCKED", "too many failed sign-ins from "
            + "this address; try again later or ask an administrator to unlock it");
      }
    }
  }

  private static long parseMaxRows(String v) {
    try {
      long n = Long.parseLong(v.trim());
      if (n >= 0) return n;
    } catch (RuntimeException ignored) {
      // falls through
    }
    throw FlightErrors.error(CallStatus.INVALID_ARGUMENT, "HDS-OPTION", "max-rows must be a whole number, 0 or more");
  }

  /** For messages and logs: printable characters only, at most 64. */
  static String printable(String s) {
    String p = s == null ? "" : s.replaceAll("[^\\p{Print}]", "?");
    return p.length() > 64 ? p.substring(0, 64) + "…" : p;
  }
}
