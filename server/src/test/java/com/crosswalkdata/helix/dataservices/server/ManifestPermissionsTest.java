package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.pentaho.helix.plugins.manifest.Manifest;
import org.pentaho.helix.plugins.manifest.Manifest.Action;
import org.pentaho.helix.plugins.manifest.Manifest.ItemKind;
import org.pentaho.helix.plugins.manifest.ManifestReader;

/**
 * The plugin's permissions live in its manifest (CWDI-498, CWBA-1112): the server registers them from there and
 * enforces what they guard. Read with the server's own manifest reader, so a manifest the server would refuse fails
 * here, and the ids the code asks for must be the ones declared.
 */
class ManifestPermissionsTest {

  static final String API = "/plugin/helix-data-services/api";

  static Manifest manifest() throws Exception {
    try (InputStream in = Files.newInputStream(Path.of("..", "hpk", "src", "main", "hpk", "helix-plugin.json"))) {
      return ManifestReader.read(in);
    }
  }

  @Test
  void theCodeAsksOnlyForDeclaredPermissions() throws Exception {
    Manifest m = manifest();
    assertEquals(List.of(PlatformAccess.QUERY, PlatformAccess.ADMIN),
        m.permissions().stream().map(Manifest.Permission::id).toList());
  }

  @Test
  void labelsInFiveLanguagesAndDefaultRoles() throws Exception {
    Manifest m = manifest();
    Manifest.Permission query = m.permission(PlatformAccess.QUERY).orElseThrow();
    assertEquals("Query data services", query.label(Locale.ENGLISH));
    assertEquals("Datendienste abfragen", query.label(Locale.GERMAN));
    assertEquals(List.of("Administrator", "Power User", "Business Analyst"), query.defaultRoles());
    assertEquals(List.of("Administrator"), m.permission(PlatformAccess.ADMIN).orElseThrow().defaultRoles());
    for (Locale l : List.of(Locale.GERMAN, Locale.FRENCH, Locale.forLanguageTag("es"), Locale.SIMPLIFIED_CHINESE)) {
      for (Manifest.Permission p : m.permissions()) {
        assertTrue(!p.label(l).equals(p.label(Locale.ENGLISH)), p.id() + " has a label in " + l);
      }
    }
  }

  @Test
  void definitionsNeedQueryToSeeAndAdminToChange() throws Exception {
    Manifest.Guarded hds = manifest().provides().guard(ItemKind.CONTENT_TYPE, "hds").orElseThrow();
    assertEquals(Set.of(PlatformAccess.QUERY), hds.required(Action.VIEW));
    assertEquals(Set.of(PlatformAccess.QUERY, PlatformAccess.ADMIN), hds.required(Action.EDIT));
  }

  @Test
  void restNeedsQueryAndTheHistoryNeedsAdmin() throws Exception {
    Manifest m = manifest();
    Manifest.Guarded api = m.provides().guard(ItemKind.REST_PATH, API).orElseThrow();
    assertEquals(Set.of(PlatformAccess.QUERY), api.required(api.actionFor("GET")));
    Manifest.Guarded history = m.provides().guard(ItemKind.REST_PATH, API + "/v1/history").orElseThrow();
    assertEquals(Set.of(PlatformAccess.ADMIN), history.required(history.actionFor("GET")));
  }
}
