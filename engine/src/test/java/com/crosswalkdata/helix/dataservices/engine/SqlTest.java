package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** SQL coverage, compared row for row with plain DuckDB on the same data, plus types, errors, cache and EXPLAIN. */
class SqlTest {
  static final long ROWS = 200_000;
  @TempDir static Path dir;
  static BufferAllocator allocator;
  static Fixture fx;
  static QueryEngine engine;
  static Connection baseline;

  @BeforeAll
  static void setUp() throws Exception {
    allocator = new RootAllocator();
    fx = new Fixture(dir, ROWS);
    engine = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(Fixture.work("work-sql")).withSlots(2));
    baseline = fx.baseline(allocator);
  }

  @AfterAll
  static void tearDown() throws Exception {
    baseline.close();
    engine.close();
    allocator.close();
  }

  record Outcome(PlannedQuery plan, List<List<String>> rows, RunningQuery rq) {}

  static Outcome run(String sql, Object... params) throws Exception {
    PlannedQuery plan = engine.prepare(sql, QueryContext.ALL);
    try (RunningQuery rq = engine.execute(plan, Arrays.asList(params), allocator, null)) {
      Schema actual = rq.result().getVectorSchemaRoot().getSchema();
      assertEquals(types(plan.resultSchema()), types(actual), "result types must be the declared types: " + sql);
      return new Outcome(plan, Fixture.read(rq.result()), rq);
    }
  }

  static List<String> types(Schema s) {
    return s.getFields().stream().map(f -> f.getName() + ":" + f.getType()).toList();
  }

  static void same(String sql, Object... params) throws Exception {
    sameAs(sql, sql, params);
  }

  static void sameAs(String sql, String duckSql, Object... params) throws Exception {
    Outcome o = run(sql, params);
    List<List<String>> expected = Fixture.baselineQuery(baseline, duckSql, params);
    assertEquals(expected, o.rows(), () -> "rows differ for " + sql + "\n" + o.plan().explain());
    assertTrue(!o.rows().isEmpty() || sql.contains("1 = 0"), "query returned nothing: " + sql);
  }

  @Test
  void filterProjectionOrderLimit() throws Exception {
    String sql = "SELECT order_id, amount FROM orders WHERE region = 'North' AND quantity > 15 "
        + "ORDER BY order_id LIMIT 20";
    same(sql);
    Outcome o = run(sql);
    ScanRequest r = o.plan().scans().get(0).request();
    assertEquals(List.of("order_id", "region", "quantity", "amount"), r.columns());
    assertEquals(2, r.filters().size(), r.toString());
    assertTrue(o.rq().scans().values().iterator().next().stats().rowsReturned.get() < ROWS / 5);
  }

  @Test
  void groupByAndAggregateNullSemantics() throws Exception {
    same("SELECT region, COUNT(*) AS n, COUNT(region) AS nr, SUM(amount) AS total, AVG(quantity) AS avg_q, "
        + "MIN(order_date) AS first_day, MAX(unit_price) AS top FROM orders GROUP BY region ORDER BY region NULLS FIRST");
    // aggregates skip NULLs; COUNT(*) does not; an empty input gives NULL sums and a zero count
    same("SELECT COUNT(*) AS n, COUNT(region) AS with_region, SUM(CASE WHEN region IS NULL THEN 1 END) AS nulls "
        + "FROM orders");
    same("SELECT COUNT(*) AS n, SUM(amount) AS s, AVG(amount) AS a, MAX(region) AS m FROM orders WHERE 1 = 0");
  }

  @Test
  void joinOfTwoServices() throws Exception {
    String sql = "SELECT c.segment, o.status, COUNT(*) AS n, SUM(o.amount) AS total "
        + "FROM orders o JOIN customers c ON o.customer_id = c.customer_id "
        + "WHERE c.country IN ('PK', 'US') AND o.order_date >= DATE '2023-01-01' "
        + "GROUP BY c.segment, o.status ORDER BY c.segment, o.status";
    same(sql);
    Outcome o = run(sql);
    assertEquals(2, o.plan().scans().size());
    String x = o.plan().explain();
    assertTrue(x.contains("country IN ['PK', 'US']"), x);
    assertTrue(x.contains("order_date >= "), x);
    same("SELECT c.country, COUNT(o.order_id) AS n FROM customers c LEFT JOIN orders o "
        + "ON o.customer_id = c.customer_id AND o.quantity > 19 GROUP BY c.country ORDER BY 1");
  }

  @Test
  void castCaseBetweenNotIn() throws Exception {
    same("SELECT order_id, CASE WHEN amount > 1000 THEN 'big' WHEN amount > 100 THEN 'medium' ELSE 'small' END AS size,"
        + " CAST(unit_price AS INTEGER) AS p, CAST(order_date AS VARCHAR) AS d, COALESCE(region, '?') AS r,"
        + " status || '-' || product AS label, NULLIF(status, 'NEW') AS st FROM orders"
        + " WHERE order_id BETWEEN 100 AND 120 AND status NOT IN ('CANCELLED', 'RETURNED') ORDER BY order_id");
    same("SELECT COUNT(*) AS n FROM orders WHERE amount NOT BETWEEN 100 AND 5000 AND region NOT IN ('North')");
  }

  @Test
  void commonFunctions() throws Exception {
    sameAs("SELECT order_id, UPPER(status) AS u, LOWER(product) AS l, TRIM(' x ') AS t, SUBSTRING(product FROM 3 FOR 2)"
            + " AS s, CHAR_LENGTH(status) AS cl, POSITION('E' IN status) AS pos, ABS(-quantity) AS a, MOD(quantity, 7)"
            + " AS m, FLOOR(unit_price) AS f, CEIL(unit_price) AS c, ROUND(amount, 0) AS r, POWER(quantity, 2) AS p,"
            + " EXTRACT(YEAR FROM order_date) AS y, EXTRACT(MONTH FROM order_date) AS mo"
            + " FROM orders WHERE order_id <= 10 ORDER BY order_id",
        "SELECT order_id, UPPER(status), LOWER(product), TRIM(' x '), SUBSTRING(product, 3, 2), LENGTH(status),"
            + " POSITION('E' IN status), ABS(-quantity), quantity % 7, FLOOR(unit_price), CEIL(unit_price),"
            + " ROUND(amount, 0), POWER(quantity, 2), EXTRACT(YEAR FROM order_date), EXTRACT(MONTH FROM order_date)"
            + " FROM orders WHERE order_id <= 10 ORDER BY order_id");
  }

  @Test
  void limitWithoutOrderIsPushedToTheSource() throws Exception {
    Outcome o = run("SELECT order_id, status FROM orders WHERE status = 'NEW' LIMIT 5");
    assertEquals(5, o.rows().size());
    assertEquals(5L, o.plan().scans().get(0).request().limit());
    assertTrue(o.rq().scans().values().iterator().next().stats().rowsRead.get() < 100);
  }

  @Test
  void serviceUsedTwiceIsReadOnceInsideTheStatement() throws Exception {
    String sql = "SELECT a.order_id, b.status FROM orders a JOIN orders b ON a.order_id = b.order_id + 1 "
        + "WHERE a.order_id < 10 ORDER BY 1";
    same(sql);
    Outcome o = run(sql);
    assertEquals(1, o.plan().scans().size());
    assertTrue(o.plan().scans().get(0).readOnce());
    assertTrue(o.plan().duckSql().startsWith("WITH hds_s0_orders AS MATERIALIZED (SELECT * FROM hds_s0_orders_src)"),
        o.plan().duckSql());
    assertEquals(ROWS, o.rq().scans().values().iterator().next().stats().rowsReturned.get(), "one full read");
  }

  @Test
  void subqueriesCtesUnionsWindows() throws Exception {
    same("SELECT COUNT(*) AS n FROM orders WHERE customer_id IN "
        + "(SELECT customer_id FROM customers WHERE segment = 'Enterprise')");
    same("SELECT COUNT(*) AS n FROM customers c WHERE NOT EXISTS "
        + "(SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id AND o.quantity = 20)");
    same("SELECT order_id, (SELECT MAX(amount) FROM orders) AS top FROM orders WHERE order_id < 3 ORDER BY 1");
    same("SELECT order_id, ROW_NUMBER() OVER (PARTITION BY region ORDER BY order_id) AS rn, "
        + "RANK() OVER (ORDER BY quantity DESC) AS rk, LAG(order_id) OVER (ORDER BY order_id) AS prior_id, "
        + "SUM(amount) OVER (PARTITION BY region ORDER BY order_id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS run "
        + "FROM orders WHERE order_id <= 30 ORDER BY order_id");
    same("WITH big AS (SELECT customer_id, SUM(amount) AS s FROM orders GROUP BY customer_id) "
        + "SELECT COUNT(*) AS n FROM big WHERE s > 10000");
    same("SELECT status AS v FROM orders WHERE order_id < 5 UNION SELECT segment FROM customers ORDER BY 1");
    same("SELECT region AS v FROM orders WHERE order_id < 50 UNION ALL SELECT country FROM customers "
        + "WHERE customer_id < 5 ORDER BY 1 NULLS FIRST");
    same("SELECT status FROM orders WHERE order_id < 100 INTERSECT SELECT 'NEW' ORDER BY 1");
    same("SELECT status FROM orders EXCEPT SELECT 'NEW' ORDER BY 1");
  }

  @Test
  void typedParameters() throws Exception {
    String sql = "SELECT COUNT(*) AS n, SUM(amount) AS total FROM orders WHERE region = ? AND amount > ? "
        + "AND order_date >= ?";
    PlannedQuery plan = engine.prepare(sql, QueryContext.ALL);
    assertEquals(List.of("VARCHAR", "DECIMAL", "DATE"), plan.parameterType().getFieldList().stream()
        .map(f -> f.getType().getSqlTypeName().name()).toList());
    same(sql, "North", new BigDecimal("500.00"), LocalDate.of(2023, 6, 1));
    Outcome o = run(sql, "West", new BigDecimal("100"), LocalDate.of(2021, 1, 1));
    assertTrue(o.plan().scans().get(0).request().filters().toString().contains("?1"), o.plan().explain());
    EngineException e = assertThrows(EngineException.class,
        () -> engine.execute(plan, List.of("North"), allocator, null));
    assertEquals("HDS-SQL-PARAMETERS", e.code());
  }

  @Test
  void resultTypesAreTheDeclaredTypes() throws Exception {
    PlannedQuery p = engine.prepare("SELECT SUM(order_id) AS s, SUM(amount) AS a, AVG(quantity) AS q, "
        + "COUNT(*) AS n, MAX(order_date) AS d FROM orders", QueryContext.ALL);
    assertEquals(List.of("s:Int(64, true)", "a:Decimal(38, 2, 128)", "q:FloatingPoint(DOUBLE)", "n:Int(64, true)",
        "d:Date(DAY)"), types(p.resultSchema()));
    run(p.sql()); // asserts the executor delivers exactly these
  }

  @Test
  void biFriendlySyntax() throws Exception {
    same("SELECT 1 AS x");
    same("SELECT 1 AS \"one\"");
    // no column of the service is used: the scan still sends one (BI tools probe with these)
    same("SELECT 1 AS x FROM customers LIMIT 3");
    same("SELECT COUNT(*) AS n FROM orders");
    same("SELECT order_id FROM orders ORDER BY order_id LIMIT 3 OFFSET 2");
    assertEquals(List.of(List.of("3"), List.of("4"), List.of("5")),
        run("SELECT order_id FROM orders ORDER BY order_id LIMIT 2, 3").rows());
    sameAs("SELECT \"order_id\" FROM ORDERS WHERE Order_Id = 7", "SELECT order_id FROM orders WHERE order_id = 7");
    sameAs("SELECT COUNT(*) AS n FROM helix.main.orders", "SELECT COUNT(*) AS n FROM orders");
    sameAs("SELECT COUNT(*) AS n FROM MAIN.Customers", "SELECT COUNT(*) AS n FROM customers");
  }

  @Test
  void errorsCarryLineColumnAndToken() {
    EngineException e = assertThrows(EngineException.class,
        () -> engine.prepare("SELECT order_id,\n  nope\nFROM orders", QueryContext.ALL));
    assertEquals("HDS-SQL-VALIDATE", e.code());
    assertEquals(2, e.line());
    assertEquals(3, e.column());
    assertEquals("nope", e.token());

    e = assertThrows(EngineException.class, () -> engine.prepare("SELECT FROM orders WHERE", QueryContext.ALL));
    assertEquals("HDS-SQL-PARSE", e.code());
    assertEquals(1, e.line());
    assertEquals(8, e.column());
    assertEquals("FROM", e.token());

    e = assertThrows(EngineException.class, () -> engine.prepare("SELECT * FROM nowhere", QueryContext.ALL));
    assertEquals("HDS-SQL-VALIDATE", e.code());
    assertEquals("nowhere", e.token());

    e = assertThrows(EngineException.class, () -> engine.prepare("DELETE FROM orders", QueryContext.ALL));
    assertEquals("HDS-SQL-VALIDATE", e.code());
  }

  @Test
  void unmappedFunctionsAreRefusedAtPlanTime() {
    for (String f : new String[] {"INITCAP(status)", "CURRENT_TIME", "OVERLAY(status PLACING 'x' FROM 1)",
        "CURRENT_USER"}) {
      EngineException e = assertThrows(EngineException.class,
          () -> engine.prepare("SELECT " + f + " AS v FROM orders", QueryContext.ALL), f);
      assertEquals("HDS-SQL-FUNCTION", e.code(), f + ": " + e.getMessage());
      assertEquals(8, e.column(), f);
    }
    EngineException e = assertThrows(EngineException.class,
        () -> engine.prepare("SELECT read_csv('/etc/hosts') AS v", QueryContext.ALL));
    assertEquals("HDS-SQL-VALIDATE", e.code(), e.getMessage()); // not a known function at all
  }

  @Test
  void plansAreCachedUntilTheCatalogChanges() throws Exception {
    String sql = "SELECT COUNT(*) AS n FROM customers WHERE segment = ?";
    PlannedQuery a = engine.prepare(sql, QueryContext.ALL);
    long built = engine.planner().plansBuilt();
    assertSame(a, engine.prepare(sql, QueryContext.ALL));
    assertEquals(built, engine.planner().plansBuilt());
    QueryContext other = new QueryContext("main", e -> true, "role:analyst");
    assertNotSame(a, engine.prepare(sql, other), "a different visibility must not share a plan");
    fx.catalog.onAclChanged("/public/customers.hds");
    PlannedQuery b = engine.prepare(sql, QueryContext.ALL);
    assertNotSame(a, b);
    // a prepared plan for a service that changed since is refused, not run with old types
    fx.publish("main", "customers", "/public/customers.hpl", List.of(
        new com.crosswalkdata.helix.dataservices.catalog.PipelineField("customer_id",
            com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType.INTEGER, 9, 0, true),
        new com.crosswalkdata.helix.dataservices.catalog.PipelineField("name",
            com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType.STRING, 40, null, false),
        new com.crosswalkdata.helix.dataservices.catalog.PipelineField("segment",
            com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType.STRING, 20, null, false),
        new com.crosswalkdata.helix.dataservices.catalog.PipelineField("country",
            com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType.STRING, 2, null, false)),
        java.util.Map.of(), List.of());
    EngineException e = assertThrows(EngineException.class,
        () -> engine.execute(b, List.of("SMB"), allocator, null));
    assertEquals("HDS-STALE", e.code());
    run(sql, "SMB");
  }

  @Test
  void visibilityHidesServices() {
    QueryContext onlyOrders = new QueryContext("main", e -> e.definition().name().equals("orders"), "orders-only");
    EngineException e = assertThrows(EngineException.class,
        () -> engine.prepare("SELECT * FROM customers", onlyOrders));
    assertEquals("HDS-SQL-VALIDATE", e.code());
    engine.prepare("SELECT * FROM orders", onlyOrders);
  }

  /** information_schema (CWDI-504): the standard views over the services the caller may see, with no scan. */
  @Test
  void informationSchemaListsWhatTheCallerMaySee() throws Exception {
    Outcome t = run("SELECT table_catalog, table_schema, table_name, table_type FROM information_schema.tables "
        + "ORDER BY table_name");
    assertEquals(List.of(List.of("helix", "main", "customers", "VIEW"), List.of("helix", "main", "orders", "VIEW")),
        t.rows());
    assertTrue(t.plan().scans().isEmpty(), "metadata must not run a pipeline");
    assertEquals(List.of(List.of("helix", "main")),
        run("SELECT catalog_name, schema_name FROM INFORMATION_SCHEMA.SCHEMATA").rows());

    Outcome c = run("SELECT column_name, ordinal_position, is_nullable, data_type, character_maximum_length, "
        + "numeric_precision, numeric_scale, datetime_precision FROM helix.information_schema.columns "
        + "WHERE table_schema = 'main' AND table_name = 'orders' ORDER BY ordinal_position");
    assertEquals(10, c.rows().size(), c.rows().toString());
    assertEquals(List.of("order_id", "1", "NO", "BIGINT", "NULL", "19", "0", "NULL"), c.rows().get(0));
    assertEquals(List.of("region", "3", "YES", "VARCHAR", "20", "NULL", "NULL", "NULL"), c.rows().get(2));
    assertEquals(List.of("amount", "8", "YES", "DECIMAL", "NULL", "12", "2", "NULL"), c.rows().get(7));
    assertEquals(List.of("order_date", "9", "YES", "DATE", "NULL", "NULL", "NULL", "0"), c.rows().get(8));

    // joins with services and other views work; quotes in values are safe
    Outcome j = run("SELECT t.table_name, COUNT(*) AS n FROM information_schema.tables t "
        + "JOIN information_schema.columns k ON k.table_name = t.table_name GROUP BY t.table_name ORDER BY 1");
    assertEquals(List.of(List.of("customers", "4"), List.of("orders", "10")), j.rows());

    QueryContext onlyOrders = new QueryContext("main", e -> e.definition().name().equals("orders"), "orders-only");
    PlannedQuery plan = engine.prepare("SELECT table_name FROM information_schema.tables", onlyOrders);
    try (RunningQuery rq = engine.execute(plan, List.of(), allocator, null)) {
      assertEquals(List.of(List.of("orders")), Fixture.read(rq.result()));
    }
    QueryContext none = new QueryContext("main", e -> false, "nothing");
    plan = engine.prepare("SELECT table_name FROM information_schema.tables", none);
    try (RunningQuery rq = engine.execute(plan, List.of(), allocator, null)) {
      assertEquals(List.of(), Fixture.read(rq.result()));
    }
  }

  @Test
  void explainShowsPlanAndPushDown() throws Exception {
    Outcome o = run("EXPLAIN PLAN FOR SELECT region, COUNT(*) AS n FROM orders WHERE status = 'NEW' "
        + "AND quantity * 2 > 10 GROUP BY region");
    String text = String.join("\n", o.rows().stream().map(r -> r.get(0)).toList());
    assertTrue(text.contains("-- logical plan"), text);
    assertTrue(text.contains("pushed filters: [status = 'NEW']"), text);
    assertTrue(text.contains("not pushed:"), text);
    assertTrue(text.contains("-- executor SQL"), text);
    assertTrue(o.rq().scans().isEmpty() || o.rq().scans().values().iterator().next().stats().rowsRead.get() == 0,
        "EXPLAIN must not run the pipeline");
  }

  @Test
  void nonTransparentColumnsAreNotFilteredAtTheSource() throws Exception {
    fx.publishOrders("sales", "orders_rollup", List.of(
        new com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition.Lineage("amount", "Sum", "amount", false,
            "Group by"),
        new com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition.Lineage("region", "Read", "region", true,
            null)));
    fx.data.put("orders_rollup", fx.data.get("orders"));
    PlannedQuery p = engine.prepare("SELECT COUNT(*) AS n FROM sales.orders_rollup WHERE amount > 100 "
        + "AND region = 'North'", QueryContext.ALL);
    ScanRequest r = p.scans().get(0).request();
    assertEquals("[region = 'North']", r.filters().toString());
    assertTrue(p.explain().contains("amount > 100") && p.explain().contains("computed by the pipeline"), p.explain());
    sameAs(p.sql(), "SELECT COUNT(*) AS n FROM orders WHERE amount > 100 AND region = 'North'");
  }
}
