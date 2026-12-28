package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;

/**
 * The administrators' page (CWDI-501): services, running queries, history and settings, under
 * {@code /plugin/helix-data-services/api/v1/admin}. The manifest guards the path with "Manage data services"; the class
 * checks again. Nothing here holds values: running queries show their SQL with literals as {@code ?}, and the history
 * never had them.
 */
@Path("/helix-data-services/api/v1/admin")
public class DataServicesAdminResource {

  private static final ObjectMapper JSON = new ObjectMapper().registerModule(new JavaTimeModule())
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

  private final Supplier<HelixServer> server;
  private final Supplier<Administration> admin;

  public DataServicesAdminResource() {
    this(PentahoHelixServer::new, () -> {
      DataServicesRuntime r = DataServicesRuntime.current();
      return r == null ? null : r.administration();
    });
  }

  DataServicesAdminResource(Supplier<HelixServer> server, Supplier<Administration> admin) {
    this.server = server;
    this.admin = admin;
  }

  /** Everything the page shows at once: whether the endpoint runs, settings, services and running queries. */
  @GET
  @Path("/overview")
  @Produces(MediaType.APPLICATION_JSON)
  public Response overview() throws IOException {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.ADMIN)) return forbidden();
    Administration a = admin.get();
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("running", a != null);
    out.put("settings", settings(s));
    if (a != null) {
      List<Map<String, Object>> services = new ArrayList<>();
      for (ServiceCatalog.Entry e : a.services()) services.add(service(e));
      services.sort((x, y) -> (x.get("project") + "." + x.get("name")).compareToIgnoreCase(y.get("project") + "."
          + y.get("name")));
      out.put("services", services);
      out.put("problems", a.problems());
      out.put("queries", a.running());
      out.put("queued", a.queued());
    }
    out.put("cache", cache(a));
    return ok(out);
  }

  /** The result cache's counters and its entries per service (no values); available=false when it is off. */
  static Map<String, Object> cache(Administration a) {
    com.crosswalkdata.helix.dataservices.engine.ResultCache c = a == null ? null : a.cache();
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("available", c != null);
    if (c == null) return m;
    var st = c.stats();
    m.put("entries", st.entries());
    m.put("bytes", st.bytes());
    m.put("budgetBytes", st.budgetBytes());
    m.put("maxEntryBytes", st.maxEntryBytes());
    m.put("hits", st.hits());
    m.put("shared", st.shared());
    m.put("misses", st.misses());
    m.put("bypassed", st.bypassed());
    m.put("oversize", st.oversize());
    m.put("evictions", st.evictions());
    m.put("defaultTtlSeconds", c.settings().defaultTtl().toSeconds());
    m.put("maxTtlSeconds", c.settings().maxTtl().toSeconds());
    Map<String, Map<String, Object>> per = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (var e : c.entries(null)) {
      Map<String, Object> s = per.computeIfAbsent(e.service(), k -> new LinkedHashMap<>(Map.of("entries", 0L,
          "bytes", 0L)));
      s.put("entries", (Long) s.get("entries") + 1);
      s.put("bytes", (Long) s.get("bytes") + e.bytes());
    }
    m.put("services", per);
    return m;
  }

  /**
   * Clears the result cache: of one service with {@code project} and {@code name}, of all without. Audited as
   * {@code data-service-cache-clear} with the administrator and what went (CWDI-497).
   */
  @POST
  @Path("/cache/clear")
  @Produces(MediaType.APPLICATION_JSON)
  public Response clearCache(@QueryParam("project") String project, @QueryParam("name") String name)
      throws IOException {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.ADMIN)) return forbidden();
    Administration a = admin.get();
    if (a == null) return off();
    if ((project == null) != (name == null)) return bad("give both project and name, or neither for all services");
    var cleared = a.clearCache(project, name, s.currentUser());
    if (cleared.isEmpty()) {
      return Response.status(Response.Status.CONFLICT).type(MediaType.TEXT_PLAIN)
          .entity("the result cache is off (cache.enabled=false)").build();
    }
    return ok(Map.of("entries", cleared.get().entries(), "bytes", cleared.get().bytes()));
  }

  /** Unpublishes a service: its definition file is deleted; the pipeline stays. Audited with the administrator. */
  @POST
  @Path("/services/unpublish")
  @Produces(MediaType.APPLICATION_JSON)
  public Response unpublish(@QueryParam("project") String project, @QueryParam("name") String name)
      throws IOException {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.ADMIN)) return forbidden();
    Administration a = admin.get();
    if (a == null) return off();
    if (project == null || name == null) return bad("project and name are required");
    try {
      a.unpublish(project, name, s.currentUser());
    } catch (RuntimeException e) {
      return Response.status(Response.Status.NOT_FOUND).type(MediaType.TEXT_PLAIN).entity(e.getMessage()).build();
    }
    return ok(Map.of("unpublished", project + "." + name));
  }

  /** Cancels any user's running query. Audited with the administrator and the query's user. */
  @POST
  @Path("/queries/{id}/cancel")
  @Produces(MediaType.APPLICATION_JSON)
  public Response cancel(@PathParam("id") long id) throws IOException {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.ADMIN)) return forbidden();
    Administration a = admin.get();
    if (a == null) return off();
    return a.cancel(id, s.currentUser()).map(q -> {
      try {
        return ok(Map.of("cancelled", q.id(), "user", String.valueOf(q.user())));
      } catch (IOException e) {
        throw new java.io.UncheckedIOException(e);
      }
    }).orElseGet(() -> Response.status(Response.Status.NOT_FOUND).type(MediaType.TEXT_PLAIN)
        .entity("query " + id + " is not running").build());
  }

  /**
   * The history, newest first, filtered by user, service and outcome.
   *
   * @param outcome {@code OK}, {@code errors} (anything else) or one code such as {@code HDS-BUSY}
   */
  @GET
  @Path("/history")
  @Produces(MediaType.APPLICATION_JSON)
  public Response history(@QueryParam("user") String user, @QueryParam("service") String service,
                          @QueryParam("outcome") String outcome, @QueryParam("hours") @DefaultValue("24") int hours,
                          @QueryParam("limit") @DefaultValue("200") int limit) throws IOException {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.ADMIN)) return forbidden();
    if (hours < 1 || hours > 24 * 366 || limit < 1 || limit > 1_000) {
      return bad("hours must be from 1 to 8784 and limit from 1 to 1000");
    }
    Administration a = admin.get();
    QueryHistory h = a == null ? null : a.history();
    List<QueryHistory.Entry> found = new ArrayList<>();
    if (h != null) {
      Instant now = Instant.now();
      String u = blank(user) ? null : user.trim();
      // read more than asked, as the service and outcome filters come after the read
      for (QueryHistory.Entry e : h.read(now.minus(Duration.ofHours(hours)), now, u, Math.min(10_000, limit * 10))) {
        if (!blank(service) && e.scans().stream().noneMatch(x -> x.service().equalsIgnoreCase(service.trim()))) continue;
        if (!blank(outcome)) {
          String o = outcome.trim().toUpperCase(Locale.ROOT);
          boolean match = o.equals("ERRORS") ? !"OK".equals(e.outcome()) && !e.outcome().startsWith("WARN-")
              : o.equals(e.outcome());
          if (!match) continue;
        }
        found.add(e);
        if (found.size() == limit) break;
      }
    }
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("running", a != null);
    out.put("queries", found);
    return ok(out);
  }

  static Map<String, Object> service(ServiceCatalog.Entry e) {
    ServiceDefinition d = e.definition();
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("project", d.project());
    m.put("name", d.name());
    m.put("description", d.description());
    m.put("owner", d.publishedBy());
    m.put("publishedAt", d.publishedAt());
    m.put("pipeline", d.pipeline().path());
    m.put("version", d.pipeline().version());
    m.put("step", d.step());
    m.put("columns", d.columns().size());
    m.put("definition", e.path());
    m.put("status", "published");
    int slash = e.path().lastIndexOf('/');
    m.put("folder", slash <= 0 ? "/" : e.path().substring(0, slash));
    return m;
  }

  /** The settings in effect, as the file says; secrets only as "set". Changed in the file, then a restart. */
  static Map<String, Object> settings(HelixServer s) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("file", "system/helix-data-services/" + PluginSettings.FILE);
    try {
      PluginSettings p = DataServicesLifecycle.read(s);
      m.put("flightEnabled", p.enabled());
      m.put("host", p.host());
      m.put("port", p.port());
      m.put("tls", p.certificateChain() != null && p.privateKey() != null);
      m.put("projects", p.projects());
      m.put("slots", p.slots());
      m.put("maxPerUser", p.maxPerUser());
      m.put("maxPerService", p.maxPerService());
      m.put("queueSeconds", p.queueTimeout().toSeconds());
      m.put("statementSeconds", p.statementTimeout().toSeconds());
      m.put("idleStreamSeconds", p.idleStream().toSeconds());
      m.put("memoryPerQuery", p.memoryLimit());
      m.put("spillPerQuery", p.maxTempSize());
      m.put("threads", p.threads());
      m.put("scanMaxRows", p.scanMaxRows());
      m.put("scanMaxBytes", p.scanMaxBytes());
      m.put("scanMaxSeconds", p.scanMaxSeconds());
      m.put("scanSource", p.scanSource());
      m.put("tray", p.tray() == null ? null : p.tray().toString());
      m.put("trayToken", p.trayToken() == null ? "not set" : "set");
      m.put("historyDays", p.historyDays());
      m.put("catalogRefreshSeconds", p.refresh().toSeconds());
      m.put("cacheEnabled", p.cacheEnabled());
      m.put("cacheBudget", PluginSettings.bytes(p.cacheBudget()));
      m.put("cacheMaxEntry", PluginSettings.bytes(p.cacheMaxEntry()));
      m.put("cacheTtlSeconds", p.cacheTtl().toSeconds());
      m.put("cacheMaxTtlSeconds", p.cacheMaxTtl().toSeconds());
    } catch (IOException | RuntimeException e) {
      m.put("error", "the settings file can't be read: " + e.getMessage());
    }
    return m;
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }

  private static Response ok(Object body) throws IOException {
    return Response.ok(JSON.writeValueAsString(body), MediaType.APPLICATION_JSON).header("Cache-Control", "no-store")
        .build();
  }

  private static Response forbidden() {
    return Response.status(Response.Status.FORBIDDEN).type(MediaType.TEXT_PLAIN)
        .entity("needs the \"Manage data services\" permission").build();
  }

  private static Response off() {
    return Response.status(Response.Status.CONFLICT).type(MediaType.TEXT_PLAIN)
        .entity("the SQL endpoint is off (flight.enabled=false)").build();
  }

  private static Response bad(String why) {
    return Response.status(Response.Status.BAD_REQUEST).type(MediaType.TEXT_PLAIN).entity(why).build();
  }
}
