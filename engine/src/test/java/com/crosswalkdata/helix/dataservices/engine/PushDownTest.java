package com.crosswalkdata.helix.dataservices.engine;

import static org.junit.jupiter.api.Assertions.*;

import com.crosswalkdata.helix.dataservices.catalog.PipelineField;
import com.crosswalkdata.helix.dataservices.catalog.Publisher;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** CWDI-493: push-down on and off give the same rows; on reads little more than the matching rows. */
class PushDownTest {
  static final long ROWS = 200_000;
  @TempDir static Path dir;
  static BufferAllocator allocator;
  static Fixture fx;
  static QueryEngine on;
  static QueryEngine off;
  static Connection baseline;

  @BeforeAll
  static void setUp() throws Exception {
    allocator = new RootAllocator();
    fx = new Fixture(dir, ROWS);
    on = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(Fixture.work("work-pd-on")).withSlots(1));
    off = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(Fixture.work("work-pd-off")).withSlots(1));
    off.planner().pushDown(false);
    baseline = fx.baseline(allocator);
  }

  @AfterAll
  static void tearDown() throws Exception {
    baseline.close();
    on.close();
    off.close();
    allocator.close();
  }

  record Run(List<List<String>> rows, long rowsReturnedBySource, ScanRequest request, PlannedQuery plan) {}

  static Run run(QueryEngine e, String sql, long maxRows, Object... params) throws Exception {
    PlannedQuery p = e.prepare(sql, QueryContext.ALL);
    try (RunningQuery q = e.execute(p, List.of(params), allocator, Duration.ZERO, maxRows)) {
      List<List<String>> rows = Fixture.read(q.result());
      long returned = q.scans().values().stream().mapToLong(s -> s.stats().rowsReturned.get()).sum();
      // a predicate the planner proves false leaves no scan at all
      return new Run(rows, returned, q.requests().isEmpty() ? null : q.requests().values().iterator().next(), p);
    }
  }

  static final String[] TERMS = {
      "region = 'North'", "region IN ('South', 'West')", "region IS NULL", "region IS NOT NULL", "region <> 'East'",
      "status = 'SHIPPED'", "status NOT IN ('NEW', 'CANCELLED')", "quantity BETWEEN 3 AND 9", "quantity > 17",
      "amount > 5000", "amount <= 250.50", "order_date >= DATE '2023-07-01'", "order_date < DATE '2021-03-01'",
      "product LIKE 'P-12%'", "shipped = TRUE", "unit_price < 20.5",
      "(region = 'North' OR quantity < 3)", "(status = 'NEW' OR (amount > 9000 AND region = 'West'))",
  };

  /** The story's differential test. */
  @Test
  void generatedQueriesSameRowsWithAndWithoutPushDown() throws Exception {
    Random rnd = new Random(493);
    int checked = 0;
    for (int i = 0; i < 40; i++) {
      List<String> where = new ArrayList<>();
      int n = 1 + rnd.nextInt(3);
      for (int k = 0; k < n; k++) where.add(TERMS[rnd.nextInt(TERMS.length)]);
      String pred = String.join(" AND ", where);
      String sql = "SELECT order_id, region, status, amount FROM orders WHERE " + pred + " ORDER BY order_id";
      Run a = run(on, sql, 0);
      Run b = run(off, sql, 0);
      assertEquals(b.rows(), a.rows(), () -> "rows differ with push-down for " + sql + "\n" + a.plan().explain());
      assertEquals(Fixture.baselineQuery(baseline, sql), a.rows(), sql);
      if (b.request() != null) assertEquals(ROWS, b.rowsReturnedBySource(), "push-down off reads everything");
      long matching = a.rows().size();
      assertTrue(a.rowsReturnedBySource() <= Math.max(1.1 * matching, matching + 1),
          () -> sql + ": source returned " + a.rowsReturnedBySource() + " rows for " + matching + " matching\n"
              + a.plan().explain());
      checked++;
    }
    assertEquals(40, checked);
  }

  @Test
  void oneUnpushableTermNeverCancelsTheOthers() throws Exception {
    Run r = run(on, "SELECT COUNT(*) AS n FROM orders WHERE quantity * 2 > 30 AND region = 'North' "
        + "AND UPPER(status) = 'NEW'", 0);
    assertEquals("[region = 'North']", r.request().filters().toString());
    assertEquals(2, r.plan().scans().get(0).notPushed().size(), r.plan().explain());
    assertEquals(Fixture.baselineQuery(baseline,
        "SELECT COUNT(*) AS n FROM orders WHERE quantity * 2 > 30 AND region = 'North' AND UPPER(status) = 'NEW'"),
        r.rows());
  }

  @Test
  void orGroupsArePushedOnlyWhole() throws Exception {
    Run whole = run(on, "SELECT COUNT(*) AS n FROM orders WHERE region = 'North' OR quantity < 3", 0);
    assertEquals(1, whole.request().filters().size());
    assertEquals(ScanRequest.Op.OR, whole.request().filters().get(0).op());
    Run partial = run(on, "SELECT COUNT(*) AS n FROM orders WHERE region = 'North' OR quantity * 2 < 6", 0);
    assertTrue(partial.request().filters().isEmpty(), partial.request().toString());
    assertEquals(Fixture.baselineQuery(baseline,
        "SELECT COUNT(*) AS n FROM orders WHERE region = 'North' OR quantity * 2 < 6"), partial.rows());
  }

  /** CWDI-489 finding: a client's max rows (DBeaver previews 200) now reaches the scan. */
  @Test
  void clientMaxRowsIsPushedToTheScanWhenSafe() throws Exception {
    Run preview = run(on, "SELECT * FROM orders WHERE status = 'NEW'", 200);
    assertEquals(200, preview.rows().size());
    assertEquals(200L, preview.request().limit());
    assertTrue(preview.rowsReturnedBySource() <= 200, "source returned " + preview.rowsReturnedBySource());

    Run plain = run(on, "SELECT * FROM orders", 200);
    assertEquals(200, plain.rows().size());
    assertTrue(plain.rowsReturnedBySource() <= 200);

    // ORDER BY, GROUP BY, an unpushed filter or a join: exactly max rows come back, but the scan reads everything
    for (String sql : new String[] {"SELECT * FROM orders ORDER BY amount DESC",
        "SELECT region, COUNT(*) AS n FROM orders GROUP BY region",
        "SELECT order_id FROM orders WHERE quantity * 2 > 10",
        "SELECT o.order_id FROM orders o JOIN customers c ON o.customer_id = c.customer_id"}) {
      Run r = run(on, sql, 3);
      assertEquals(3, r.rows().size(), sql);
      assertNull(r.request().limit(), sql);
    }
    Run sorted = run(on, "SELECT order_id, amount FROM orders ORDER BY amount DESC, order_id", 5);
    assertEquals(Fixture.baselineQuery(baseline,
        "SELECT order_id, amount FROM orders ORDER BY amount DESC, order_id LIMIT 5"), sorted.rows());
    // a smaller LIMIT in the query wins
    assertEquals(2L, run(on, "SELECT order_id FROM orders LIMIT 2", 100).request().limit());
  }

  @Test
  void columnToParameterMapping() throws Exception {
    Publisher.Request base = new Publisher.Request("sales", "orders_by_region", null, "/public/sales/obr.hpl", "1",
        "Output", List.of(
            new PipelineField("order_id", PipelineField.PipelineFieldType.INTEGER, 9, 0, true),
            new PipelineField("region", PipelineField.PipelineFieldType.STRING, 20, null, false)),
        null, null, null, null, "test", null,
        List.of(new ServiceDefinition.ColumnParameter("region", "REGION")));
    fx.publisher.publish(base);
    fx.data.put("orders_by_region", GeneratedData.orders(1000));
    PlannedQuery p = on.prepare("SELECT COUNT(*) AS n FROM sales.orders_by_region WHERE region = ?",
        QueryContext.ALL);
    try (RunningQuery q = on.execute(p, List.of("West"), allocator, null)) {
      q.result();
      assertEquals(java.util.Map.of("REGION", List.of("West")), q.requests().values().iterator().next().parameters());
    }
    PlannedQuery in = on.prepare("SELECT COUNT(*) AS n FROM sales.orders_by_region WHERE region IN ('North', 'East')",
        QueryContext.ALL);
    // the planner keeps IN values sorted
    assertEquals(java.util.Map.of("REGION", List.of("East", "North")), in.scans().get(0).request().parameters());
    assertTrue(in.explain().contains("pipeline parameters: {REGION=[East, North]}"), in.explain());
    PlannedQuery none = on.prepare("SELECT COUNT(*) AS n FROM sales.orders_by_region WHERE region <> 'North'",
        QueryContext.ALL);
    assertTrue(none.scans().get(0).request().parameters().isEmpty());
  }

  /** CWDI-616: a bound value on a TIMESTAMP column stays with the engine; on a DATE column it still goes to the source. */
  @Test
  void boundValuesOnTimestampColumnsStayWithTheEngine() throws Exception {
    fx.publish("sales", "orders_ts", "/public/sales/orders_ts.hpl", List.of(
        new PipelineField("order_id", PipelineField.PipelineFieldType.INTEGER, 9, 0, true),
        new PipelineField("order_date", PipelineField.PipelineFieldType.DATE, null, null, false)),
        java.util.Map.of(), List.of());
    PlannedQuery ts = on.prepare("SELECT COUNT(*) AS n FROM sales.orders_ts WHERE order_date >= ? AND order_id = ?",
        QueryContext.ALL);
    assertEquals("TIMESTAMP", fx.catalog.get("sales", "orders_ts").orElseThrow().definition().columns().get(1).type()
        .name().toString(), "a Kettle Date without a declared type is published as TIMESTAMP");
    ScanRequest r = ts.scans().get(0).request();
    assertEquals(1, r.filters().size(), ts.explain());
    assertEquals("order_id", r.filters().get(0).column(), ts.explain());
    assertTrue(ts.scans().get(0).notPushed().stream().anyMatch(n -> n.contains("not supported at the source")),
        ts.explain());

    PlannedQuery date = on.prepare("SELECT COUNT(*) AS n FROM orders WHERE order_date >= ?", QueryContext.ALL);
    assertEquals(1, date.scans().get(0).request().filters().size(), date.explain());
    assertTrue(date.scans().get(0).notPushed().isEmpty(), date.explain());
  }
}
