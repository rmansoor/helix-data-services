package com.crosswalkdata.helix.dataservices.server;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * REST under {@code /plugin/helix-data-services/api/v1}: the JDBC driver download and the connection details the
 * console shows, and the REST query API (CWDI-496: query, explain, cancel, services; contract in api/openapi.yaml). The manifest guards these paths with "Query data services" (the server answers 403 before this class
 * runs); the class checks again, so a server that doesn't enforce guards still can't hand the driver out.
 */
@Path("/helix-data-services/api/v1")
public class DataServicesResource {

  static final String DRIVER_PREFIX = "helix-jdbc-";
  private static final ObjectMapper JSON = new ObjectMapper();

  private final Supplier<HelixServer> server;
  private final Supplier<com.crosswalkdata.helix.dataservices.engine.QueryHistory> history;
  private final Supplier<RestQueries> rest;

  public DataServicesResource() {
    this(PentahoHelixServer::new, () -> {
      DataServicesRuntime r = DataServicesRuntime.current();
      return r == null ? null : r.history();
    }, () -> {
      DataServicesRuntime r = DataServicesRuntime.current();
      return r == null ? null : r.rest();
    });
  }

  DataServicesResource(Supplier<HelixServer> server) {
    this(server, () -> null, () -> null);
  }

  DataServicesResource(Supplier<HelixServer> server,
                       Supplier<com.crosswalkdata.helix.dataservices.engine.QueryHistory> history) {
    this(server, history, () -> null);
  }

  DataServicesResource(Supplier<HelixServer> server,
                       Supplier<com.crosswalkdata.helix.dataservices.engine.QueryHistory> history,
                       Supplier<RestQueries> rest) {
    this.server = server;
    this.history = history;
    this.rest = rest;
  }

  // ------------------------------------------------------------------ REST queries (CWDI-496, design 6.4)

  static final String PROBLEM = "application/problem+json";

  /**
   * Runs SQL as the signed-in user and streams the result in the format the Accept header asks for: Arrow stream,
   * NDJSON (the default) or CSV. Errors before the result starts are problem details; how a started result ended is
   * its NDJSON last line, the CSV trailer {@code Helix-Query-Status}, or for Arrow a stream broken off without its end
   * marker; and always the query history. The query id is in the {@code Helix-Query-Id} header, for cancel.
   */
  @POST
  @Path("/query")
  @Consumes(MediaType.APPLICATION_JSON)
  public Response query(byte[] body, @HeaderParam("Accept") String accept,
                        @Context jakarta.servlet.http.HttpServletResponse http) {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.QUERY)) return problem(403, "HDS-PERMISSION", "needs the \"Query data services\" permission");
    RestQueries q = rest.get();
    if (q == null) return off();
    Optional<RestQueries.Format> format = RestQueries.Format.of(accept);
    if (format.isEmpty()) {
      return problem(406, "HDS-REQUEST", "the result comes as application/vnd.apache.arrow.stream, "
          + "application/x-ndjson or text/csv");
    }
    RestQueries.Started started;
    try {
      started = q.start(s.currentUser(), RestQueries.parse(body == null ? new byte[0] : body));
    } catch (RestQueries.BadRequest e) {
      return problem(400, "HDS-REQUEST", e.getMessage());
    } catch (com.crosswalkdata.helix.dataservices.engine.EngineException e) {
      return problem(e);
    }
    java.util.concurrent.atomic.AtomicReference<String> status = new java.util.concurrent.atomic.AtomicReference<>(
        "error; code=HDS-INTERNAL");
    RestQueries.Format f = format.get();
    boolean trailer = f != RestQueries.Format.ARROW && trailers(http, status);
    jakarta.ws.rs.core.StreamingOutput out = o -> {
      RestQueries.Outcome outcome = q.write(started, f, o);
      status.set(RestQueries.status(outcome, started.query().id));
    };
    Response.ResponseBuilder r = Response.ok(out, f.mediaType + (f == RestQueries.Format.ARROW ? ""
            : "; charset=utf-8"))
        .header(RestQueries.QUERY_ID_HEADER, started.query().id)
        .header("Cache-Control", "no-store");
    if (trailer) r.header("Trailer", RestQueries.STATUS_TRAILER);
    return r.build();
  }

  /** Asks the container to send the status trailer after the body; false where it can't (HTTP/1.0, tests). */
  private static boolean trailers(jakarta.servlet.http.HttpServletResponse http,
                                  java.util.concurrent.atomic.AtomicReference<String> status) {
    if (http == null) return false;
    try {
      http.setTrailerFields(() -> Map.of(RestQueries.STATUS_TRAILER, status.get()));
      return true;
    } catch (IllegalStateException | UnsupportedOperationException e) {
      return false;
    }
  }

  /** The plan of a query, without running it. POST, so the SQL never lands in a URL, which access logs keep. */
  @POST
  @Path("/explain")
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces({MediaType.APPLICATION_JSON, PROBLEM})
  public Response explain(byte[] body) throws IOException {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.QUERY)) return problem(403, "HDS-PERMISSION", "needs the \"Query data services\" permission");
    RestQueries q = rest.get();
    if (q == null) return off();
    try {
      RestQueries.Request r = RestQueries.parse(body == null ? new byte[0] : body);
      return json(Map.of("plan", q.explain(s.currentUser(), r.sql(), r.project())));
    } catch (RestQueries.BadRequest e) {
      return problem(400, "HDS-REQUEST", e.getMessage());
    } catch (com.crosswalkdata.helix.dataservices.engine.EngineException e) {
      return problem(e);
    }
  }

  /** Cancels the caller's own running query; "Manage data services" cancels anyone's. Audited. */
  @POST
  @Path("/query/{id}/cancel")
  @Produces({MediaType.APPLICATION_JSON, PROBLEM})
  public Response cancel(@PathParam("id") long id) throws IOException {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.QUERY)) return problem(403, "HDS-PERMISSION", "needs the \"Query data services\" permission");
    RestQueries q = rest.get();
    if (q == null) return off();
    String user = s.currentUser();
    Optional<com.crosswalkdata.helix.dataservices.engine.RunningQuery.Live> c = q.cancel(user, id,
        s.isAllowed(PlatformAccess.ADMIN));
    if (c.isEmpty()) return problem(404, "HDS-NOT-FOUND", "no running query " + id + " of yours");
    s.audit(AdminActions.CANCEL, HelixServer.AuditOutcome.OK, user, String.join(", ", c.get().services()),
        "cancelled query " + id + " of " + c.get().user());
    return json(Map.of("cancelled", id));
  }

  /** The services the caller may query, with columns, parameters and annotations. */
  @GET
  @Path("/services")
  @Produces({MediaType.APPLICATION_JSON, PROBLEM})
  public Response services() throws IOException {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.QUERY)) return problem(403, "HDS-PERMISSION", "needs the \"Query data services\" permission");
    RestQueries q = rest.get();
    if (q == null) return off();
    return json(Map.of("services", q.services(s.currentUser())));
  }

  /** One service; 404 also when it exists but the caller may not query it. */
  @GET
  @Path("/services/{project}/{name}")
  @Produces({MediaType.APPLICATION_JSON, PROBLEM})
  public Response service(@PathParam("project") String project, @PathParam("name") String name) throws IOException {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.QUERY)) return problem(403, "HDS-PERMISSION", "needs the \"Query data services\" permission");
    RestQueries q = rest.get();
    if (q == null) return off();
    Optional<Map<String, Object>> d = q.service(s.currentUser(), project, name);
    return d.isPresent() ? json(d.get())
        : problem(404, "HDS-NOT-FOUND", "no service " + project + "." + name + " that you may query");
  }

  private static Response json(Object o) throws IOException {
    return Response.ok(HISTORY_JSON.writeValueAsString(o), MediaType.APPLICATION_JSON)
        .header("Cache-Control", "no-store").build();
  }

  private static Response off() {
    return problem(409, "HDS-OFF", "data services are off on this server (flight.enabled=false)");
  }

  /** An engine error as problem details, with the status its code means. */
  static Response problem(com.crosswalkdata.helix.dataservices.engine.EngineException e) {
    Response r = problem(status(e.code()), e.code(), RestQueries.detail(e));
    if (e.code().equals("HDS-BUSY") || e.code().equals("HDS-RESOURCES")) {
      return Response.fromResponse(r).header("Retry-After", "5").build();
    }
    return r;
  }

  static int status(String code) {
    if (code.startsWith("HDS-SQL") || code.equals("HDS-STALE") || code.equals("HDS-OPTION")
        || code.equals("HDS-REQUEST")) {
      return 400;
    }
    return switch (code) {
      case "HDS-PERMISSION" -> 403;
      case "HDS-NOT-FOUND", "HDS-STATEMENT" -> 404;
      case "HDS-CANCELLED" -> 409;
      case "HDS-ROW-LIMIT" -> 422;
      case "HDS-BUSY", "HDS-RESOURCES" -> 503;
      case "HDS-TIMEOUT" -> 504;
      default -> 500;
    };
  }

  /** RFC 9457 problem details, with the Helix code. */
  static Response problem(int status, String code, String detail) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("type", "urn:helix:data-services:" + code);
    m.put("title", title(status));
    m.put("status", status);
    m.put("code", code);
    m.put("detail", detail);
    try {
      return Response.status(status).type(PROBLEM).entity(HISTORY_JSON.writeValueAsString(m))
          .header("Cache-Control", "no-store").build();
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  private static String title(int status) {
    return switch (status) {
      case 400 -> "Bad Request";
      case 403 -> "Forbidden";
      case 404 -> "Not Found";
      case 406 -> "Not Acceptable";
      case 409 -> "Conflict";
      case 422 -> "Unprocessable Content";
      case 503 -> "Service Unavailable";
      case 504 -> "Gateway Timeout";
      default -> "Internal Server Error";
    };
  }

  /**
   * The query history (CWDI-499), newest first: plan, push-down decisions, timings, row counts and outcome of each
   * query, never values. Administrators only ("Administer data services").
   *
   * @param user  only this user's queries; empty for all
   * @param hours how far back, at most the retention time
   * @param limit at most this many entries (1 to 1,000)
   */
  @GET
  @Path("/history")
  @Produces(MediaType.APPLICATION_JSON)
  public Response history(@jakarta.ws.rs.QueryParam("user") String user,
                          @jakarta.ws.rs.QueryParam("hours") @jakarta.ws.rs.DefaultValue("24") int hours,
                          @jakarta.ws.rs.QueryParam("limit") @jakarta.ws.rs.DefaultValue("200") int limit)
      throws IOException {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.ADMIN)) {
      return Response.status(Response.Status.FORBIDDEN).type(MediaType.TEXT_PLAIN)
          .entity("needs the \"Administer data services\" permission").build();
    }
    if (hours < 1 || hours > 24 * 366 || limit < 1 || limit > 1_000) {
      return Response.status(Response.Status.BAD_REQUEST).type(MediaType.TEXT_PLAIN)
          .entity("hours must be from 1 to 8784 and limit from 1 to 1000").build();
    }
    com.crosswalkdata.helix.dataservices.engine.QueryHistory h = history.get();
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("running", h != null);
    java.time.Instant now = java.time.Instant.now();
    out.put("queries", h == null ? List.of() : h.read(now.minus(java.time.Duration.ofHours(hours)), now,
        user == null || user.isBlank() ? null : user.trim(), limit));
    return Response.ok(HISTORY_JSON.writeValueAsString(out), MediaType.APPLICATION_JSON)
        .header("Cache-Control", "no-store").build();
  }

  private static final ObjectMapper HISTORY_JSON = new ObjectMapper()
      .registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule())
      .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

  /** The thin JDBC driver jar, as shipped with this plugin. */
  @GET
  @Path("/driver")
  @Produces("application/java-archive")
  public Response driver() throws IOException {
    HelixServer s = server.get();
    if (!allowed(s)) return forbidden();
    Optional<java.nio.file.Path> jar = driverJar(s);
    if (jar.isEmpty()) {
      return Response.status(Response.Status.NOT_FOUND).type(MediaType.TEXT_PLAIN)
          .entity("the JDBC driver is not part of this installation").build();
    }
    java.nio.file.Path file = jar.get();
    return Response.ok((jakarta.ws.rs.core.StreamingOutput) out -> Files.copy(file, out))
        .type("application/java-archive")
        .header("Content-Disposition", "attachment; filename=\"" + file.getFileName() + "\"")
        .header("Content-Length", Files.size(file))
        .header("X-Content-SHA256", sha256(file))
        .header("Cache-Control", "no-store")
        .build();
  }

  /** What a tool needs to connect: whether the endpoint runs, its port, the URL to use, and the driver file. */
  @GET
  @Path("/connection")
  @Produces(MediaType.APPLICATION_JSON)
  public Response connection(@Context UriInfo uri) throws IOException {
    HelixServer s = server.get();
    if (!allowed(s)) return forbidden();
    DataServicesRuntime r = DataServicesRuntime.current();
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("running", r != null);
    if (r != null) {
      String host = uri == null || uri.getBaseUri() == null ? "server" : uri.getBaseUri().getHost();
      out.put("port", r.port());
      out.put("tls", true);
      out.put("jdbcUrl", "jdbc:helix://" + host + ":" + r.port());
      out.put("projects", r.catalog.projects().names());
    }
    Optional<java.nio.file.Path> jar = driverJar(s);
    if (jar.isPresent()) {
      Map<String, Object> d = new LinkedHashMap<>();
      d.put("file", jar.get().getFileName().toString());
      d.put("size", Files.size(jar.get()));
      d.put("sha256", sha256(jar.get()));
      d.put("driverClass", "com.crosswalkdata.helix.jdbc.HelixDriver");
      d.put("download", uri == null ? "driver"
          : uri.getBaseUriBuilder().path(DataServicesResource.class).path("driver").build().getRawPath());
      d.put("javaOptions", List.of("--add-opens=java.base/java.nio=ALL-UNNAMED"));
      out.put("driver", d);
    }
    return Response.ok(JSON.writeValueAsString(out), MediaType.APPLICATION_JSON).header("Cache-Control", "no-store")
        .build();
  }

  /**
   * A page to open from the console: how to connect, with the driver download. Plain HTML with no script, so it
   * works in any browser the console runs in.
   */
  @GET
  @Path("/connect")
  @Produces(MediaType.TEXT_HTML)
  public Response connect(@Context UriInfo uri) throws IOException {
    HelixServer s = server.get();
    if (!allowed(s)) return forbidden();
    DataServicesRuntime r = DataServicesRuntime.current();
    String host = uri == null || uri.getBaseUri() == null ? "server" : uri.getBaseUri().getHost();
    StringBuilder h = new StringBuilder("<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">"
        + "<title>Helix Data Services: connect</title><style>body{font:15px/1.5 system-ui,sans-serif;max-width:46em;"
        + "margin:2em auto;padding:0 1em;color:#1d2433}code,pre{background:#f2f4f7;padding:.1em .3em;border-radius:4px}"
        + "pre{padding:.8em;overflow:auto}table{border-collapse:collapse}td{padding:.25em 1em .25em 0;vertical-align:top}"
        + "a.button{display:inline-block;background:#1f5fd6;color:#fff;padding:.5em 1em;border-radius:6px;"
        + "text-decoration:none}</style></head><body><h1>Connect to Helix Data Services</h1>");
    if (r == null) {
      h.append("<p>The SQL endpoint is not running on this server. An administrator turns it on in "
          + "<code>system/helix-data-services/data-services.properties</code> (<code>flight.enabled=true</code>, "
          + "with a TLS certificate).</p>");
    } else {
      String url = "jdbc:helix://" + host + ":" + r.port();
      h.append("<table><tr><td>JDBC URL</td><td><code>").append(html(url)).append("</code></td></tr>")
          .append("<tr><td>Driver class</td><td><code>com.crosswalkdata.helix.jdbc.HelixDriver</code></td></tr>")
          .append("<tr><td>Flight SQL (ADBC, ODBC)</td><td><code>grpc+tls://").append(html(host)).append(':')
          .append(r.port()).append("</code></td></tr><tr><td>Projects</td><td>")
          .append(html(String.join(", ", r.catalog.projects().names()))).append("</td></tr>")
          .append("<tr><td>Sign in</td><td>your Helix user name and password, or an API token</td></tr></table>");
    }
    Optional<java.nio.file.Path> jar = driverJar(s);
    if (jar.isPresent()) {
      String download = uri == null ? "driver"
          : uri.getBaseUriBuilder().path(DataServicesResource.class).path("driver").build().getRawPath();
      h.append("<h2>JDBC driver</h2><p><a class=\"button\" href=\"").append(html(download)).append("\">Download ")
          .append(html(jar.get().getFileName().toString())).append("</a></p><p>SHA-256 <code>")
          .append(sha256(jar.get())).append("</code></p><p>Java tools need <code>")
          .append("--add-opens=java.base/java.nio=ALL-UNNAMED</code> (DBeaver already has it).</p>");
    }
    h.append("</body></html>");
    return Response.ok(h.toString(), MediaType.TEXT_HTML_TYPE.withCharset("UTF-8"))
        .header("Cache-Control", "no-store")
        .header("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'self'")
        .build();
  }

  static String html(String s) {
    StringBuilder out = new StringBuilder(s.length());
    for (char c : s.toCharArray()) {
      switch (c) {
        case '<' -> out.append("&lt;");
        case '>' -> out.append("&gt;");
        case '&' -> out.append("&amp;");
        case '"' -> out.append("&quot;");
        case '\'' -> out.append("&#39;");
        default -> out.append(c);
      }
    }
    return out.toString();
  }

  private static boolean allowed(HelixServer s) {
    return s.isAllowed(PlatformAccess.QUERY) || s.isAllowed(PlatformAccess.ADMIN);
  }

  private static Response forbidden() {
    return Response.status(Response.Status.FORBIDDEN).type(MediaType.TEXT_PLAIN)
        .entity("needs the \"Query data services\" permission").build();
  }

  static Optional<java.nio.file.Path> driverJar(HelixServer s) throws IOException {
    java.nio.file.Path folder = s.pluginFolder().resolve("drivers");
    if (!Files.isDirectory(folder)) return Optional.empty();
    try (Stream<java.nio.file.Path> files = Files.list(folder)) {
      return files.filter(Files::isRegularFile)
          .filter(f -> f.getFileName().toString().startsWith(DRIVER_PREFIX) && f.getFileName().toString().endsWith(".jar"))
          .sorted().reduce((a, b) -> b);
    }
  }

  static String sha256(java.nio.file.Path file) throws IOException {
    try (InputStream in = new DigestInputStream(Files.newInputStream(file), MessageDigest.getInstance("SHA-256"))) {
      in.transferTo(java.io.OutputStream.nullOutputStream());
      return HexFormat.of().formatHex(((DigestInputStream) in).getMessageDigest().digest());
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
