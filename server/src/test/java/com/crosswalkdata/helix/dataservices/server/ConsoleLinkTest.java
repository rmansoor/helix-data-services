package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;

/**
 * CWDI-515: the plugin declares the console's account-menu link to its connect page, with an access address that
 * only users with the permission pass, and a label in every console language.
 */
class ConsoleLinkTest {
  static final Path PLUGIN = Path.of("src/main/plugin");

  @Test
  void pluginXmlDeclaresTheLinkAndItsBundle() throws Exception {
    var f = DocumentBuilderFactory.newInstance();
    f.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
    var doc = f.newDocumentBuilder().parse(PLUGIN.resolve("plugin.xml").toFile());
    Element overlay = (Element) doc.getElementsByTagName("overlay").item(0);
    assertEquals("helix.console.helix-data-services", overlay.getAttribute("id"));
    assertEquals("content/helix-data-services/resources/messages", overlay.getAttribute("resourcebundle"));
    Element link = (Element) overlay.getElementsByTagName("user-link").item(0);
    assertEquals("${console.connect}", link.getAttribute("label"));
    assertEquals("plugin/helix-data-services/api/v1/connect", link.getAttribute("url"));
    assertEquals("plugin/helix-data-services/api/v1/connection", link.getAttribute("access"));
    Element staticPath = (Element) doc.getElementsByTagName("static-path").item(0);
    assertEquals("/helix-data-services/resources", staticPath.getAttribute("url"));
    assertEquals("resources", staticPath.getAttribute("localFolder"));
  }

  @Test
  void theLabelExistsInEveryConsoleLanguage() throws Exception {
    for (String suffix : List.of("", "_es", "_de", "_zh", "_fr")) {
      Path file = PLUGIN.resolve("resources/messages" + suffix + ".properties");
      Properties p = new Properties();
      try (Reader r = Files.newBufferedReader(file, StandardCharsets.ISO_8859_1)) {
        p.load(r);
      }
      String label = p.getProperty("console.connect");
      assertTrue(label != null && !label.isBlank(), file + " has no console.connect");
      assertTrue(Files.readString(file, StandardCharsets.ISO_8859_1).chars().allMatch(c -> c < 128),
          file + " must be ASCII (\\u escapes)");
    }
  }

  /** The access address is the one the permission guards: without "Query data services" it answers 403. */
  @Test
  void theAccessAddressNeedsThePermission() throws Exception {
    Path dir = Files.createTempDirectory("hds-515");
    FakeServer server = new FakeServer(dir.resolve("plugin"), dir.resolve("repo"));
    DataServicesResource r = new DataServicesResource(() -> server);
    server.permissions.put("author", java.util.Set.of());
    server.permissions.put("power", java.util.Set.of(PlatformAccess.QUERY));
    assertEquals(403, server.asUser("author", () -> r.connection(null)).getStatus());
    assertEquals(200, server.asUser("power", () -> r.connection(null)).getStatus());
  }
}
