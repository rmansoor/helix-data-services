package com.crosswalkdata.helix.dataservices.flight;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.engine.Fixture;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The story's test with the ADBC Flight SQL driver (Python). Opt-in, because CI has no Python ADBC:
 * {@code mvn test -pl flight -Dtest=AdbcPythonTest -Dhds.python=/path/to/venv/bin/python}.
 */
@EnabledIfSystemProperty(named = "hds.python", matches = ".+")
class AdbcPythonTest {

  @Test
  void preparedStatementWithDateAndQuotedTextThousandTimes() throws Exception {
    try (FlightTestSupport t = new FlightTestSupport("adbc", 20_000, true, SignInGuard.defaults(),
        SessionTokens.defaults())) {
      long plansBefore = t.engine.planner().plansBuilt();
      Path script = Path.of("src/test/python/adbc_prepared_check.py").toAbsolutePath();
      ProcessBuilder pb = new ProcessBuilder(System.getProperty("hds.python"), "-I", script.toString(),
          Integer.toString(t.port()), t.certificate.toString()).redirectErrorStream(true);
      pb.environment().put("HDS_TEST_USER", "analyst");
      pb.environment().put("HDS_TEST_PASSWORD", t.passwords.get("analyst"));
      Process p = pb.start();
      String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      assertTrue(p.waitFor(10, TimeUnit.MINUTES));
      System.out.println("ADBC OUTPUT:\n" + out);
      assertEquals(0, p.exitValue(), out);
      assertTrue(out.contains("TABLES helix.main.customers,helix.main.orders"), out);
      List<String> results = out.lines().filter(l -> l.startsWith("RESULT ")).toList();
      assertEquals(10, results.size());
      try (var a = new RootAllocator(); var base = t.fx.baseline(a)) {
        for (String r : results) {
          String[] f = r.split(" ");
          List<List<String>> expected = Fixture.baselineQuery(base, "SELECT COUNT(*) AS n, SUM(quantity) AS q FROM "
              + "orders WHERE order_date >= ? AND region <> ?", LocalDate.parse(f[1]), "North' OR '1'='1");
          assertEquals(expected.get(0), new ArrayList<>(List.of(f[2], f[3])), r);
        }
      }
      assertEquals(1, t.engine.planner().plansBuilt() - plansBefore, "plans built for 1,000 executions");
    }
  }
}
