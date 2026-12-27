package com.crosswalkdata.helix.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.flight.FlightTestSupport;
import com.crosswalkdata.helix.dataservices.flight.SessionTokens;
import com.crosswalkdata.helix.dataservices.flight.SignInGuard;
import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Test;

/**
 * The jar users download: one file that works on its own, in a class loader with nothing else, and holds no pipeline
 * engine (no Calcite planner, no DuckDB, no Helix server code) and nothing outside its own and its shaded packages.
 */
class ShadedJarIT {

  static Path jar() {
    return Path.of(System.getProperty("helix.jdbc.jar"));
  }

  @Test
  void theJarHoldsOnlyTheDriverAndItsShadedLibraries() throws Exception {
    List<String> outside = new ArrayList<>();
    int classes = 0;
    try (JarFile j = new JarFile(jar().toFile())) {
      for (JarEntry e : java.util.Collections.list(j.entries())) {
        String n = e.getName();
        if (!n.endsWith(".class")) continue;
        classes++;
        boolean ours = n.startsWith("com/crosswalkdata/helix/jdbc/");
        if (!ours) outside.add(n);
        if (n.startsWith("com/crosswalkdata/helix/jdbc/shaded/org/apache/calcite/rel/")
            || n.contains("org/duckdb/") || n.contains("helix/dataservices/")) {
          throw new AssertionError("engine code in the driver: " + n);
        }
      }
    }
    List<String> packages = outside.stream().map(n -> n.contains("/") ? n.substring(0, n.lastIndexOf('/')) : n)
        .distinct().sorted().toList();
    assertEquals(List.of(), packages, outside.size() + " classes outside the driver's packages");
    System.out.printf("SHADED JAR: %s, %.1f MB, %d classes%n", jar().getFileName(),
        Files.size(jar()) / 1024.0 / 1024.0, classes);
  }

  @Test
  void theJarConnectsAndQueriesOnItsOwn() throws Exception {
    try (FlightTestSupport t = new FlightTestSupport("jdbc-it", 5_000, true, SignInGuard.defaults(),
        SessionTokens.defaults());
         URLClassLoader loader = new URLClassLoader(new URL[] {jar().toUri().toURL()},
             ClassLoader.getPlatformClassLoader())) {
      Driver driver = null;
      for (Driver d : ServiceLoader.load(Driver.class, loader)) {
        if (d.getClass().getName().equals("com.crosswalkdata.helix.jdbc.HelixDriver")) driver = d;
      }
      assertTrue(driver != null, "the jar registers its driver");
      Properties p = new Properties();
      p.setProperty("user", "analyst");
      p.setProperty("password", t.passwords.get("analyst"));
      String url = "jdbc:helix://127.0.0.1:" + t.port() + "?tlsRootCerts=" + new File(t.certificate.toString());
      try (Connection c = driver.connect(url, p); Statement st = c.createStatement();
           ResultSet rs = st.executeQuery("SELECT COUNT(*) AS n FROM orders")) {
        assertTrue(rs.next());
        assertEquals(5_000, rs.getLong(1));
        assertEquals("Helix Data Services", c.getMetaData().getDatabaseProductName());
      }
    }
  }
}
