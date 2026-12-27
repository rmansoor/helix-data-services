package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;
import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The driver download and the connection details: only with "Query data services" (or "Manage data services"). */
class DataServicesResourceTest {

  @TempDir Path dir;
  FakeServer server;
  DataServicesResource resource;
  byte[] jar = "not really a jar".getBytes();

  @BeforeEach
  void setUp() throws Exception {
    server = new FakeServer(dir.resolve("plugin"), dir.resolve("repo"));
    Files.createDirectories(dir.resolve("plugin/drivers"));
    Files.write(dir.resolve("plugin/drivers/helix-jdbc-0.1.0.jar"), "older".getBytes());
    Files.write(dir.resolve("plugin/drivers/helix-jdbc-0.1.1.jar"), jar);
    Files.write(dir.resolve("plugin/drivers/notes.txt"), "x".getBytes());
    resource = new DataServicesResource(() -> server);
  }

  Response as(String user, java.util.concurrent.Callable<Response> call) throws Exception {
    return server.asUser(user, call);
  }

  @Test
  void theDriverNeedsThePermission() throws Exception {
    server.permissions.put("ann", Set.of(PlatformAccess.QUERY));
    server.permissions.put("root", Set.of(PlatformAccess.ADMIN));
    assertEquals(403, as("eve", resource::driver).getStatus());
    assertEquals(403, as("eve", () -> resource.connection(null)).getStatus());
    assertEquals(200, as("root", resource::driver).getStatus());

    Response r = as("ann", resource::driver);
    assertEquals(200, r.getStatus());
    assertEquals("attachment; filename=\"helix-jdbc-0.1.1.jar\"", r.getHeaderString("Content-Disposition"));
    String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(jar));
    assertEquals(sha, r.getHeaderString("X-Content-SHA256"));
    assertEquals("no-store", r.getHeaderString("Cache-Control"));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    ((StreamingOutput) r.getEntity()).write(out);
    assertEquals(new String(jar), out.toString());
  }

  @Test
  void connectionDetailsWhenTheEndpointIsOff() throws Exception {
    server.permissions.put("ann", Set.of(PlatformAccess.QUERY));
    Response r = as("ann", () -> resource.connection(null));
    assertEquals(200, r.getStatus());
    JsonNode j = new ObjectMapper().readTree((String) r.getEntity());
    assertEquals(false, j.get("running").asBoolean());
    assertEquals("helix-jdbc-0.1.1.jar", j.get("driver").get("file").asText());
    assertEquals(jar.length, j.get("driver").get("size").asInt());
    assertEquals("com.crosswalkdata.helix.jdbc.HelixDriver", j.get("driver").get("driverClass").asText());
  }

  @Test
  void theConnectPageLinksTheDriverAndEscapes() throws Exception {
    server.permissions.put("ann", Set.of(PlatformAccess.QUERY));
    assertEquals(403, as("eve", () -> resource.connect(null)).getStatus());
    Response r = as("ann", () -> resource.connect(null));
    assertEquals(200, r.getStatus());
    String page = (String) r.getEntity();
    assertTrue(page.contains("not running"), page);
    assertTrue(page.contains("href=\"driver\""), page);
    assertTrue(page.contains("helix-jdbc-0.1.1.jar"), page);
    assertTrue(r.getHeaderString("Content-Security-Policy").startsWith("default-src 'none'"));
    assertEquals("&lt;b a=&quot;1&quot;&gt;&amp;&#39;", DataServicesResource.html("<b a=\"1\">&'"));
  }

  @Test
  void noDriverIsA404() throws Exception {
    server.permissions.put("ann", Set.of(PlatformAccess.QUERY));
    Files.delete(dir.resolve("plugin/drivers/helix-jdbc-0.1.0.jar"));
    Files.delete(dir.resolve("plugin/drivers/helix-jdbc-0.1.1.jar"));
    assertEquals(404, as("ann", resource::driver).getStatus());
    assertTrue(!new ObjectMapper().readTree((String) as("ann", () -> resource.connection(null)).getEntity())
        .has("driver"));
  }

  /** CWDI-499: administrators read the query history; others can't. */
  @Test
  void theHistoryIsForAdministrators() throws Exception {
    java.time.Instant now = java.time.Instant.now();
    var h = new com.crosswalkdata.helix.dataservices.engine.FileQueryHistory(dir.resolve("history"), 30,
        java.time.Clock.systemUTC());
    h.record(new com.crosswalkdata.helix.dataservices.engine.QueryHistory.Entry(7, "ann", now.minusSeconds(5), 0, 25,
        3, "OK", null, "-- logical plan", 0, List.of()));
    h.record(new com.crosswalkdata.helix.dataservices.engine.QueryHistory.Entry(8, "bob", now.minusSeconds(1), 0, 25,
        0, "HDS-BUSY", "busy", "-- logical plan", 0, List.of()));
    DataServicesResource r = new DataServicesResource(() -> server, () -> h);
    server.permissions.put("ann", Set.of(PlatformAccess.QUERY));
    server.permissions.put("root", Set.of(PlatformAccess.ADMIN));
    assertEquals(403, as("ann", () -> r.history(null, 24, 200)).getStatus());
    Response all = as("root", () -> r.history(null, 24, 200));
    assertEquals(200, all.getStatus());
    com.fasterxml.jackson.databind.JsonNode n = new com.fasterxml.jackson.databind.ObjectMapper()
        .readTree((String) all.getEntity());
    assertEquals(2, n.get("queries").size());
    assertEquals("HDS-BUSY", n.get("queries").get(0).get("outcome").asText(), "newest first");
    assertTrue(n.get("queries").get(0).get("started").isTextual(), "times as ISO text");
    Response annOnly = as("root", () -> r.history("ann", 24, 200));
    assertEquals(1, new com.fasterxml.jackson.databind.ObjectMapper().readTree((String) annOnly.getEntity())
        .get("queries").size());
    assertEquals(400, as("root", () -> r.history(null, 0, 200)).getStatus());
  }
}
