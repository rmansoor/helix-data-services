package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Who may query what (design section 10, the two checks):
 * <ol>
 *   <li>the permission {@value #QUERY} ("Query data services"), declared by the plugin and given to Authenticated on
 *   first install;</li>
 *   <li>READ on the service's definition file, by the repository's own ACL.</li>
 * </ol>
 * Both are worked out as the user, with the user's roles, and kept for a short while per user (and per catalog
 * version), so a metadata call or a query doesn't ask the repository once per service. A failed check means "not
 * allowed": nothing is decided on a guess.
 */
final class PlatformAccess {

  /**
   * The plugin's two permissions. They are declared, with their labels in five languages, their default roles and
   * what each guards, in the plugin's manifest ({@code hpk/src/main/hpk/helix-plugin.json}), not here: the server
   * registers them from there (CWBA-1112). These ids only name them for the plugin's own checks;
   * {@code ManifestPermissionsTest} keeps the two in step.
   */
  static final String QUERY = "dataservices.query";
  static final String ADMIN = "dataservices.admin";

  private static final Logger LOG = Logger.getLogger(PlatformAccess.class.getName());

  private final HelixServer server;
  private final ServiceCatalog catalog;
  private final Duration keep;
  private final Clock clock;
  private final Map<String, Seen> seen = new ConcurrentHashMap<>();

  private record Seen(Instant at, long catalogVersion, boolean mayQuery, Set<String> readable) {}

  PlatformAccess(HelixServer server, ServiceCatalog catalog, Duration keep, Clock clock) {
    this.server = server;
    this.catalog = catalog;
    this.keep = keep;
    this.clock = clock;
  }

  /** Whether the user holds "Query data services". */
  boolean mayQuery(String user) {
    return seen(user).mayQuery();
  }

  /** The user's view: services in the default project unless the connection names another, and only readable ones. */
  QueryContext context(String user) {
    return new QueryContext(ProjectList.DEFAULT, e -> visible(user, e), "user:" + user);
  }

  boolean visible(String user, ServiceCatalog.Entry e) {
    Seen s = seen(user);
    return s.mayQuery() && s.readable().contains(e.path());
  }

  /** Forgets what is known about one user (or everyone, with null), for example after a role change. */
  void forget(String user) {
    if (user == null) seen.clear();
    else seen.remove(user);
  }

  private Seen seen(String user) {
    Instant now = clock.instant();
    long version = catalog.version();
    Seen s = seen.get(user);
    if (s != null && s.catalogVersion() == version && s.at().plus(keep).isAfter(now)) return s;
    Seen fresh = look(user, now, version);
    seen.put(user, fresh);
    return fresh;
  }

  private Seen look(String user, Instant now, long version) {
    try {
      return server.asUser(user, () -> {
        boolean may = server.isAllowed(QUERY);
        Set<String> readable = new HashSet<>();
        if (may) {
          for (ServiceCatalog.Entry e : catalog.list(null, null, x -> true)) {
            if (server.canRead(e.path())) readable.add(e.path());
          }
        }
        return new Seen(now, version, may, Set.copyOf(readable));
      });
    } catch (Exception e) {
      LOG.log(Level.WARNING, "Data services could not check the access of user ''{0}''; nothing is shown to them: {1}",
          new Object[] {user, e.toString()});
      return new Seen(now, version, false, Set.of());
    }
  }
}
