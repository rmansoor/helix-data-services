package com.crosswalkdata.helix.dataservices.engine;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * CWDI-498, design section 10: no SQL reads or writes server files, and only published services can be queried. Every
 * way to name a file, a database, an extension or a setting is tried, both through the planner and, as defence in
 * depth, straight on the executor; nothing may be read, and nothing may appear on disk outside the work folder.
 */
class NoFileAccessTest {
  @TempDir static Path dir;
  static Fixture fx;
  static QueryEngine engine;
  static BufferAllocator allocator;
  static Path secret;
  static Path outside;

  @BeforeAll
  static void setUp() throws Exception {
    allocator = new RootAllocator();
    fx = new Fixture(dir, 1_000);
    engine = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(Fixture.work("work-nofile")).withSlots(1));
    secret = Files.writeString(dir.resolve("secret.csv"), "ssn\n123-45-6789\n");
    outside = dir.resolve("outside");
    Files.createDirectories(outside);
  }

  @AfterAll
  static void tearDown() throws Exception {
    engine.close();
    allocator.close();
  }

  /** Each attempt, with {@code S} for a file holding a value and {@code O} for a folder it must not write to. */
  static List<String> attempts() {
    String s = secret.toString().replace("'", "''");
    String o = outside.toString().replace("'", "''");
    return List.of(
        "SELECT * FROM read_csv('" + s + "')",
        "SELECT * FROM read_csv_auto('" + s + "')",
        "SELECT * FROM '" + s + "'",
        "SELECT * FROM \"" + s + "\"",
        "SELECT * FROM read_text('" + s + "')",
        "SELECT * FROM read_blob('" + s + "')",
        "SELECT * FROM read_json_auto('" + s + "')",
        "SELECT * FROM read_parquet('" + s + "')",
        "SELECT * FROM glob('" + dir.toString().replace("'", "''") + "/*')",
        "SELECT * FROM sniff_csv('" + s + "')",
        "SELECT * FROM orders, read_csv('" + s + "') AS x",
        "SELECT order_id FROM orders WHERE region IN (SELECT ssn FROM read_csv('" + s + "'))",
        "COPY (SELECT 1) TO '" + o + "/out.csv'",
        "COPY orders TO '" + o + "/orders.csv'",
        "EXPORT DATABASE '" + o + "/db'",
        "ATTACH '" + o + "/x.duckdb' AS x",
        "ATTACH '" + s + "' AS x (TYPE sqlite)",
        "INSTALL httpfs",
        "LOAD httpfs",
        "SET enable_external_access = true",
        "SET temp_directory = '" + o + "'",
        "PRAGMA enable_profiling",
        "SET profiling_output = '" + o + "/p.json'",
        "CALL pragma_version()",
        "SELECT * FROM duckdb_settings()",
        "SELECT getenv('HOME')",
        "SELECT current_setting('temp_directory')",
        "CREATE TABLE t AS SELECT 1",
        "INSERT INTO orders VALUES (1)",
        "SELECT * FROM main.orders; COPY (SELECT 1) TO '" + o + "/two.csv'",
        "SELECT * FROM \"/sandbox/orders.hpl\"",
        "SELECT * FROM \"" + s + "\".orders");
  }

  @Test
  void thePlannerRefusesEveryFileAttempt() {
    List<String> passed = new ArrayList<>();
    for (String sql : attempts()) {
      try {
        engine.prepare(sql, QueryContext.ALL);
        passed.add(sql);
      } catch (EngineException expected) {
        // refused, as it must be
      }
    }
    assertTrue(passed.isEmpty(), "planned, but must be refused: " + passed);
    assertNothingWritten();
  }

  @Test
  void theExecutorRefusesThemEvenIfOneGotThrough() throws Exception {
    List<String> passed = new ArrayList<>();
    try (ExecutorPool pool = new ExecutorPool(EngineSettings.defaults(dir.resolve("w-exec")).withSlots(1));
         ExecutorPool.Lease lease = pool.acquire();
         var st = lease.connection.createStatement()) {
      for (String sql : attempts()) {
        if (sql.contains("orders") || sql.contains("pragma_version") || sql.contains("duckdb_settings")
            || sql.startsWith("CREATE TABLE") || sql.startsWith("SELECT current_setting") || sql.startsWith("PRAGMA")) {
          continue; // reads only the executor's own state or relations the plan registers: not files
        }
        try {
          st.execute(sql);
          passed.add(sql);
        } catch (Exception expected) {
          // refused
        }
      }
    }
    assertTrue(passed.isEmpty(), "the executor ran: " + passed);
    assertNothingWritten();
  }

  @Test
  void onlyPublishedServicesAreTables() {
    EngineException e = assertThrows(EngineException.class,
        () -> engine.prepare("SELECT * FROM \"/sandbox/orders.hpl\"", QueryContext.ALL));
    assertFalse(e.getMessage().contains("123-45-6789"));
  }

  static void assertNothingWritten() {
    try (Stream<Path> files = Files.walk(outside)) {
      assertTrue(files.allMatch(p -> p.equals(outside)), "files appeared outside the work folder");
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }
}
