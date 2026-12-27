package com.crosswalkdata.helix.dataservices.server;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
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
 * console shows. The manifest guards these paths with "Query data services" (the server answers 403 before this class
 * runs); the class checks again, so a server that doesn't enforce guards still can't hand the driver out.
 */
@Path("/helix-data-services/api/v1")
public class DataServicesResource {

  static final String DRIVER_PREFIX = "helix-jdbc-";
  private static final ObjectMapper JSON = new ObjectMapper();

  private final Supplier<HelixServer> server;
  private final Supplier<com.crosswalkdata.helix.dataservices.engine.QueryHistory> history;

  public DataServicesResource() {
    this(PentahoHelixServer::new, () -> {
      DataServicesRuntime r = DataServicesRuntime.current();
      return r == null ? null : r.history();
    });
  }

  DataServicesResource(Supplier<HelixServer> server) {
    this(server, () -> null);
  }

  DataServicesResource(Supplier<HelixServer> server,
                       Supplier<com.crosswalkdata.helix.dataservices.engine.QueryHistory> history) {
    this.server = server;
    this.history = history;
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
