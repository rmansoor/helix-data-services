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
    Element overlay = overlay(doc, "helix.console.helix-data-services");
    assertEquals("content/helix-data-services/resources/messages", overlay.getAttribute("resourcebundle"));
    Element link = (Element) overlay.getElementsByTagName("user-link").item(0);
    assertEquals("${console.connect}", link.getAttribute("label"));
    assertEquals("plugin/helix-data-services/api/v1/connect", link.getAttribute("url"));
    assertEquals("plugin/helix-data-services/api/v1/connection", link.getAttribute("access"));
    Element staticPath = (Element) doc.getElementsByTagName("static-path").item(0);
    assertEquals("/helix-data-services/resources", staticPath.getAttribute("url"));
    assertEquals("resources", staticPath.getAttribute("localFolder"));
  }

  static Element overlay(org.w3c.dom.Document doc, String id) {
    var all = doc.getElementsByTagName("overlay");
    for (int i = 0; i < all.getLength(); i++) {
      Element e = (Element) all.item(i);
      if (id.equals(e.getAttribute("id"))) return e;
    }
    throw new AssertionError("no overlay " + id);
  }

  /** CWDI-501: Administration > Data services, the plugin's own page. */
  @Test
  void pluginXmlDeclaresTheAdminPanel() throws Exception {
    var f = DocumentBuilderFactory.newInstance();
    f.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
    var doc = f.newDocumentBuilder().parse(PLUGIN.resolve("plugin.xml").toFile());
    Element overlay = overlay(doc, "admin.perspective.overlay.helix-data-services");
    Element item = (Element) overlay.getElementsByTagName("treeitem").item(0);
    assertEquals("mantleXulHandler.loadAdminContent('helix-data-services', "
        + "'content/helix-data-services/resources/web/admin.html')", item.getAttribute("command"));
    assertEquals("${admin.label}", ((Element) overlay.getElementsByTagName("treecell").item(0)).getAttribute("label"));
    assertTrue(Files.isRegularFile(PLUGIN.resolve("resources/web/admin.html")));
    assertTrue(Files.isRegularFile(PLUGIN.resolve("resources/web/admin.js")));
  }

  @Test
  void theLabelExistsInEveryConsoleLanguage() throws Exception {
    for (String suffix : List.of("", "_es", "_de", "_zh", "_fr")) {
      Path file = PLUGIN.resolve("resources/messages" + suffix + ".properties");
      Properties p = new Properties();
      try (Reader r = Files.newBufferedReader(file, StandardCharsets.ISO_8859_1)) {
        p.load(r);
      }
      for (String key : List.of("console.connect", "admin.label")) {
        String label = p.getProperty(key);
        assertTrue(label != null && !label.isBlank(), file + " has no " + key);
      }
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
  /**
   * CWDI-619: each language of the admin page's texts names a key once. A second "services" (the plural forms) once
   * replaced the tab label, and the page showed [object Object].
   */
  @Test
  void adminPageTextsHaveNoDuplicateKeys() throws Exception {
    String js = Files.readString(PLUGIN.resolve("resources/web/admin.js"), StandardCharsets.UTF_8);
    int start = js.indexOf("var TEXT = {");
    assertTrue(start >= 0, "admin.js has no TEXT table");
    java.util.Map<String, java.util.Set<String>> keys = new java.util.LinkedHashMap<>();
    java.util.List<String> duplicates = new java.util.ArrayList<>();
    int depth = 0;
    String language = null;
    StringBuilder word = new StringBuilder();
    for (int i = js.indexOf('{', start); i < js.length(); i++) {
      char c = js.charAt(i);
      if (c == '\'' || c == '"') { // skip a string literal
        for (i++; i < js.length() && js.charAt(i) != c; i++) if (js.charAt(i) == '\\') i++;
        word.setLength(0);
        continue;
      }
      if (c == '{') {
        depth++;
        word.setLength(0);
        continue;
      }
      if (c == '}') {
        if (--depth == 0) break;
        word.setLength(0);
        continue;
      }
      if (Character.isJavaIdentifierPart(c)) {
        word.append(c);
        continue;
      }
      if (c == ':' && word.length() > 0) {
        if (depth == 1) {
          language = word.toString();
          keys.put(language, new java.util.HashSet<>());
        } else if (depth == 2 && !keys.get(language).add(word.toString())) {
          duplicates.add(language + "." + word);
        }
      }
      if (!Character.isWhitespace(c)) word.setLength(0);
    }
    assertEquals(java.util.Set.of("en", "de", "es", "fr", "zh"), keys.keySet());
    assertTrue(duplicates.isEmpty(), "keys named twice: " + duplicates);
    assertTrue(keys.get("en").contains("services") && keys.get("en").contains("serviceCount"));
  }
}
