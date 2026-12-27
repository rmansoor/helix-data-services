package com.crosswalkdata.helix.dataservices.engine;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

/**
 * CWDI-491 test idea: a 50 M row GROUP BY with a 512 MB limit completes with spill while the Java heap barely grows.
 * Takes about a minute and a few GB of spill, so it runs only with {@code -Dhds.big=true}.
 */
@EnabledIfSystemProperty(named = "hds.big", matches = "true")
class BigQueryTest {
  @TempDir Path dir;

  @Test
  void fiftyMillionRowGroupByWithin512MB() throws Exception {
    long rows = Long.getLong("hds.big.rows", 50_000_000L);
    Fixture fx = new Fixture(dir, rows);
    try (RootAllocator allocator = new RootAllocator();
         QueryEngine e = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(dir.resolve("work"))
             .withSlots(1).withMemory("512MB", "20GB").withThreads(4))) {
      String sql = "SELECT order_id, customer_id, SUM(amount) AS total, COUNT(*) AS n FROM orders "
          + "GROUP BY order_id, customer_id ORDER BY total DESC, order_id LIMIT 10";
      System.gc();
      long heap0 = ResourceTest.heapUsed();
      long peakHeap = heap0;
      long t0 = System.nanoTime();
      try (RunningQuery rq = e.execute(e.prepare(sql, QueryContext.ALL), List.of(), allocator, null)) {
        List<List<String>> out = Fixture.read(rq.result());
        peakHeap = Math.max(peakHeap, ResourceTest.heapUsed());
        long ms = (System.nanoTime() - t0) / 1_000_000;
        System.out.printf("BIG: %,d rows GROUP BY with 512 MB: %d ms (%.2f M rows/s), max spill %.0f MB, "
                + "heap delta %.0f MB, Arrow peak %.0f MB%n", rows, ms, rows / 1e3 / ms, rq.maxSpillBytes() / 1e6,
            (peakHeap - heap0) / 1e6, allocator.getPeakMemoryAllocation() / 1e6);
        assertEquals(10, out.size());
        assertTrue(rq.maxSpillBytes() > 0);
      }
    }
  }
}
