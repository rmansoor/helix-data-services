package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.platform.access.PlatformAccess;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/**
 * CWBA-1288: the platform accessor ships once, in the server's WEB-INF/lib. This plugin must never carry its classes: a
 * plugin with its own class loader would get a second PlatformBridge class, and no bridge. The pom's enforcer rule
 * keeps the jar out of lib/; this test keeps the classes out of the plugin's own jar.
 */
class PlatformAccessNotBundledTest {

  @Test
  void theAccessorComesFromTheServersJarNotFromThisPlugin() throws Exception {
    Path classes = Path.of(PentahoHelixServer.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    assertTrue(Files.isDirectory(classes) || Files.isRegularFile(classes), String.valueOf(classes));
    if (Files.isDirectory(classes)) {
      assertFalse(Files.exists(classes.resolve("com/crosswalkdata/platform/access")),
          "the plugin's own classes hold the platform accessor");
    }
    String accessorJar = PlatformAccess.class.getProtectionDomain().getCodeSource().getLocation().getPath();
    assertTrue(accessorJar.matches(".*/platform-access-[^/]*\\.jar"), accessorJar);
  }
}
