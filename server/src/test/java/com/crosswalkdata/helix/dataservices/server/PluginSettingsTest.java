package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.StringReader;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.Test;

class PluginSettingsTest {

  static final Path FOLDER = Path.of("/srv/pentaho-solutions/system/helix-data-services");

  static PluginSettings read(String text) throws Exception {
    Properties p = new Properties();
    p.load(new StringReader(text));
    return PluginSettings.from(p, FOLDER, v -> v.startsWith("ENC:") ? "decrypted-" + v.substring(4) : v);
  }

  @Test
  void defaultsAreOffAndSafe() throws Exception {
    PluginSettings s = read("");
    assertFalse(s.enabled());
    assertEquals(32010, s.port());
    assertEquals(4, s.slots());
    assertEquals("512MB", s.memoryLimit());
    assertEquals(Duration.ofSeconds(60), s.refresh());
    assertNull(s.tray());
    assertEquals(1_000_000, s.scanMaxRows());
    assertEquals(List.of(), s.projects());
    assertEquals(4, s.maxPerUser());
    assertEquals(8, s.maxPerService());
    assertEquals(Duration.ofSeconds(30), s.queueTimeout());
    assertEquals(Duration.ofMinutes(5), s.idleStream());
  }

  @Test
  void theCacheIsOnWithTwoGigabytesAndTenMinutesByDefault() throws Exception {
    PluginSettings s = read("");
    assertTrue(s.cacheEnabled());
    assertEquals(2L << 30, s.cacheBudget());
    assertEquals(512L << 20, s.cacheMaxEntry());
    assertEquals(Duration.ofMinutes(10), s.cacheTtl());
    assertEquals(Duration.ofDays(1), s.cacheMaxTtl());
    PluginSettings t = read("cache.enabled=false\ncache.budget=1GB\ncache.ttlSeconds=60\n");
    assertFalse(t.cacheEnabled());
    assertEquals(1L << 30, t.cacheBudget());
    assertEquals(256L << 20, t.cacheMaxEntry(), "a quarter of the budget");
    assertEquals(Duration.ofSeconds(60), t.cacheTtl());
    assertEquals(100L << 20, read("cache.maxEntry=100 MB\n").cacheMaxEntry());
    assertThrows(IllegalArgumentException.class, () -> read("cache.budget=lots\n"));
    assertThrows(IllegalArgumentException.class, () -> read("cache.budget=1GB\ncache.maxEntry=2GB\n"));
    assertThrows(IllegalArgumentException.class, () -> read("cache.budget=10\n"));
  }

  @Test
  void admissionLimitsAreRead() throws Exception {
    PluginSettings s = read("engine.maxPerUser=0\nengine.maxPerService=2\nengine.queueSeconds=5\n");
    assertEquals(0, s.maxPerUser());
    assertEquals(2, s.maxPerService());
    assertEquals(Duration.ofSeconds(5), s.queueTimeout());
    assertThrows(IllegalArgumentException.class, () -> read("engine.maxPerUser=-1\n"));
  }

  @Test
  void theShippedFileReadsAsTheDefaults() throws Exception {
    Properties p = new Properties();
    try (var in = java.nio.file.Files.newBufferedReader(Path.of("src/main/plugin/data-services.properties"))) {
      p.load(in);
    }
    assertEquals(read("").toString(), PluginSettings.from(p, FOLDER, v -> v).toString());
  }

  @Test
  void enabledNeedsTls() throws Exception {
    var e = assertThrows(IllegalArgumentException.class, () -> read("flight.enabled=true"));
    assertTrue(e.getMessage().contains("TLS"), e.getMessage());
    PluginSettings s = read("flight.enabled=true\ntls.certificate=tls/cert.pem\ntls.privateKey=/etc/hds/key.pem\n"
        + "flight.port=7711\nprojects=sales, finance\n");
    assertTrue(s.enabled());
    assertEquals(FOLDER.resolve("tls/cert.pem"), s.certificateChain());
    assertEquals(Path.of("/etc/hds/key.pem"), s.privateKey());
    assertEquals(7711, s.port());
    assertEquals(List.of("sales", "finance"), s.projects());
  }

  @Test
  void typosAndBadValuesAreRefused() {
    assertTrue(assertThrows(IllegalArgumentException.class, () -> read("flight.prot=1")).getMessage()
        .contains("flight.prot"));
    assertThrows(IllegalArgumentException.class, () -> read("flight.port=70000"));
    assertThrows(IllegalArgumentException.class, () -> read("flight.enabled=yes"));
    assertThrows(IllegalArgumentException.class, () -> read("catalog.refreshSeconds=1"));
    assertThrows(IllegalArgumentException.class, () -> read("scan.maxRows=20000000"));
    assertThrows(IllegalArgumentException.class, () -> read("tray.url=file:///etc/passwd\ntray.token=x"));
    assertThrows(IllegalArgumentException.class, () -> read("tray.url=https://tray.example.com"));
  }

  @Test
  void scansAreServerRunsWhenOfferedUnlessTrayIsChosen() throws Exception {
    assertEquals("auto", read("").scanSource());
    assertEquals("tray", read("scan.source=Tray\ntray.url=https://tray.example.com:8670\ntray.token=t").scanSource());
    assertTrue(assertThrows(IllegalArgumentException.class, () -> read("scan.source=tray")).getMessage()
        .contains("tray.url"));
    assertThrows(IllegalArgumentException.class, () -> read("scan.source=worker"));
  }

  @Test
  void theTrayTokenIsDecryptedAndNeverShown() throws Exception {
    PluginSettings s = read("tray.url=https://tray.example.com:8670\ntray.token=ENC:abc\ntray.repository=helix");
    assertEquals("decrypted-abc", s.trayToken());
    assertEquals("helix", s.trayRepository());
    assertFalse(s.toString().contains("abc"), s.toString());
    assertTrue(s.toString().contains("token set"));
  }
}
