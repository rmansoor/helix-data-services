package com.crosswalkdata.helix.dataservices.pushdown;

import static org.junit.jupiter.api.Assertions.*;

import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.catalog.SqlType;
import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest.Op;
import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest.PushedFilter;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class WorkerPushDownTest {

  static ServiceDefinition definition(boolean rowForRow, List<String> required) {
    return definition("TABLE_INPUT", rowForRow, required);
  }

  static ServiceDefinition definition(String kind, boolean rowForRow, List<String> required) {
    LineageAnalyzer.Result r = LineageAnalyzer.analyse(LineageAnalyzerTest.typical(), "Output",
        List.of("order_id", "region", "status", "amount", "order_date", "total"));
    List<ServiceDefinition.Lineage> lineage = new ArrayList<>(r.lineage());
    lineage.removeIf(l -> l.column().equals("order_date"));
    lineage.add(new ServiceDefinition.Lineage("order_date", "Read orders", "odate", true, null));
    return new ServiceDefinition(1, "orders", "main", null, new ServiceDefinition.PipelineRef("/p/o.hpl", "3"),
        "Output", List.of(
            new ServiceDefinition.Column("order_id", SqlType.of(SqlType.Name.BIGINT), false, "INTEGER"),
            new ServiceDefinition.Column("region", SqlType.varchar(10), true, "STRING"),
            new ServiceDefinition.Column("status", SqlType.varchar(10), true, "STRING"),
            new ServiceDefinition.Column("amount", SqlType.decimal(12, 2), true, "BIGNUMBER"),
            new ServiceDefinition.Column("order_date", SqlType.of(SqlType.Name.DATE), true, "DATE"),
            new ServiceDefinition.Column("total", SqlType.of(SqlType.Name.DOUBLE), true, "NUMBER")),
        List.of(new ServiceDefinition.Parameter("min_date", SqlType.of(SqlType.Name.DATE), "MIN_DATE", "2020-01-01")),
        lineage, null, "t", Instant.EPOCH,
        List.of(new ServiceDefinition.SourcePlan("Read orders", kind, rowForRow, required)),
        List.of(new ServiceDefinition.ColumnParameter("region", "REGION")));
  }

  @Test
  void pushesTransparentTermsOneByOne() {
    ServiceDefinition d = definition(true, List.of("qty", "price"));
    ScanRequest scan = new ScanRequest("main", "orders", List.of("order_id", "amount", "total"), List.of(
        new PushedFilter("region", Op.EQ, List.of("North")),
        new PushedFilter("total", Op.GT, List.of(new BigDecimal("10"))),
        PushedFilter.or(List.of(new PushedFilter("amount", Op.GT, List.of(new BigDecimal("500"))),
            new PushedFilter("status", Op.IS_NULL, List.of())))), 100L, Map.of("REGION", List.of("North")));
    WorkerPushDown.Plan p = WorkerPushDown.plan(d, scan);
    assertEquals(List.of("id", "amt", "qty", "price"), p.read().columns());
    assertEquals("[region = 'North', (amt > 500) OR (status IS_NULL)]", p.read().filters().toString());
    assertTrue(p.notPushed().get(0).startsWith("total > 10"), p.notPushed().toString());
    assertTrue(p.notPushed().contains("LIMIT (a filter is not pushed)"), p.notPushed().toString());
    assertNull(p.read().limit());
    assertEquals(Map.of("MIN_DATE", "2020-01-01", "REGION", "North"), p.parameterValues());
  }

  @Test
  void limitOnlyWhenRowForRowAndAllFiltersPushed() {
    ScanRequest scan = new ScanRequest("main", "orders", List.of("order_id"),
        List.of(new PushedFilter("region", Op.EQ, List.of("North"))), 50L);
    assertEquals(50L, WorkerPushDown.plan(definition(true, List.of()), scan).read().limit());
    assertNull(WorkerPushDown.plan(definition(true, List.of()), scan).read().stopAfter(), "the source's LIMIT does it");
    WorkerPushDown.Plan p = WorkerPushDown.plan(definition(false, List.of()), scan);
    assertNull(p.read().limit());
    assertTrue(p.notPushed().get(0).contains("drops rows"), p.notPushed().toString());
    assertEquals(50L, p.read().stopAfter(), "CWDI-511: every filter goes to the source, so the scan stops at the service step");
  }

  @Test
  void noStopAfterWhenAFilterStaysWithTheEngineOrThereIsNone() {
    ScanRequest unpushed = new ScanRequest("main", "orders", List.of("order_id"),
        List.of(new PushedFilter("total", Op.GT, List.of(new BigDecimal("10")))), 50L);
    WorkerPushDown.Plan p = WorkerPushDown.plan(definition(false, List.of("qty", "price")), unpushed);
    assertNull(p.read().stopAfter());
    assertNull(p.read().limit());
    assertTrue(p.notPushed().contains("LIMIT (a filter is not pushed)"), p.notPushed().toString());
    // with no filter the scan's own limit stops it; the push-down needs no stopAfter
    ScanRequest bare = new ScanRequest("main", "orders", List.of("order_id"), List.of(), 50L);
    assertNull(WorkerPushDown.plan(definition(false, List.of()), bare).read().stopAfter());
  }

  @Test
  void aMongoDbInputTakesFiltersAndColumnsButNeverTheLimit() {
    ScanRequest scan = new ScanRequest("main", "orders", List.of("order_id"),
        List.of(new PushedFilter("region", Op.EQ, List.of("North"))), 50L);
    for (boolean rowForRow : new boolean[] {true, false}) {
      WorkerPushDown.Plan p = WorkerPushDown.plan(definition("MONGODB_INPUT", rowForRow, List.of()), scan);
      assertEquals(StepKind.MONGODB_INPUT, p.read().kind());
      assertEquals(List.of("id"), p.read().columns());
      assertEquals("[region = 'North']", p.read().filters().toString());
      assertNull(p.read().limit());
      assertNull(p.read().stopAfter(), "the worker writes wider filters: no row is sure to meet the query");
      assertTrue(p.notPushed().get(0).startsWith("LIMIT (a MongoDB input"), p.notPushed().toString());
    }
  }

  @Test
  void noPlanMeansNothingPushed() {
    ServiceDefinition d = definition(true, List.of());
    ServiceDefinition bare = new ServiceDefinition(1, d.name(), d.project(), null, d.pipeline(), d.step(), d.columns(),
        d.parameters(), d.lineage(), null, "t", Instant.EPOCH);
    WorkerPushDown.Plan p = WorkerPushDown.plan(bare, new ScanRequest("main", "orders", List.of("order_id"),
        List.of(), 5L));
    assertNull(p.read());
    assertEquals(List.of("the service has no push-down plan"), p.notPushed());
  }

  @Test
  void parameterValuesAreTypedNeverRawText() {
    ServiceDefinition d = definition(true, List.of());
    assertEquals("North,South", WorkerPushDown.parameterValues(d, new ScanRequest("main", "orders", List.of(),
        List.of(), null, Map.of("REGION", List.of("North", "South")))).get("REGION"));
    assertEquals("2024-02-29", WorkerPushDown.parameterValues(d, new ScanRequest("main", "orders", List.of(),
        List.of(), null, Map.of("MIN_DATE", List.of((int) LocalDate.of(2024, 2, 29).toEpochDay())))).get("MIN_DATE"));
    for (Map<String, List<Object>> bad : List.<Map<String, List<Object>>>of(
        Map.of("REGION", List.of("much too long for ten")), Map.of("MIN_DATE", List.of("2024-13-01")),
        Map.of("REGION", List.of(42L)), Map.of("OTHER", List.of("x")))) {
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
          () -> WorkerPushDown.parameterValues(d, new ScanRequest("main", "orders", List.of(), List.of(), null, bad)));
      assertTrue(e.getMessage().startsWith("HDS-PARAMETERS"), e.getMessage());
    }
    List<Object> withNull = new ArrayList<>();
    withNull.add(null);
    assertThrows(IllegalArgumentException.class, () -> WorkerPushDown.parameterValues(d,
        new ScanRequest("main", "orders", List.of(), List.of(), null, Map.of("REGION", withNull))));
  }

  // ------------------------------------------------------------------ the wrapped SQL on a real database

  static final String AUTHOR_SQL = "SELECT id, region, status, qty, price, amt, odate FROM orders -- the author's own\n;";

  static Connection db() throws Exception {
    Connection c = DriverManager.getConnection("jdbc:duckdb:");
    try (Statement st = c.createStatement()) {
      st.execute("CREATE TABLE orders AS SELECT i AS id, CASE WHEN i % 10 = 0 THEN NULL ELSE ['North','South','O''Hara',"
          + "'50%_off'][1 + i % 4] END AS region, ['NEW','SHIPPED'][1 + i % 2] AS status, i % 20 AS qty, "
          + "(i % 97) * 1.5 AS price, CAST((i % 1000) * 1.25 AS DECIMAL(12,2)) AS amt, "
          + "DATE '2024-01-01' + CAST(i % 366 AS INTEGER) AS odate FROM range(1, 5001) t(i)");
    }
    return c;
  }

  static long count(Connection c, String sql, List<Object> binds) throws Exception {
    try (PreparedStatement ps = c.prepareStatement("SELECT COUNT(*) FROM (" + sql + ") x")) {
      for (int i = 0; i < binds.size(); i++) ps.setObject(i + 1, binds.get(i));
      try (ResultSet rs = ps.executeQuery()) {
        rs.next();
        return rs.getLong(1);
      }
    }
  }

  @Test
  void wrappedSqlMatchesTheSameFilterAppliedLater() throws Exception {
    ServiceDefinition d = definition(true, List.of());
    int day = (int) LocalDate.of(2024, 6, 1).toEpochDay();
    List<PushedFilter> filters = List.of(
        new PushedFilter("region", Op.IN, List.of("O'Hara", "50%_off", "North")),
        new PushedFilter("order_date", Op.GE, List.of(day)),
        new PushedFilter("amount", Op.LT, List.of(new BigDecimal("900.00"))),
        PushedFilter.or(List.of(new PushedFilter("status", Op.EQ, List.of("NEW")),
            PushedFilter.and(List.of(new PushedFilter("order_id", Op.LE, List.of(100L)),
                new PushedFilter("region", Op.IS_NOT_NULL, List.of()))))));
    String expectedWhere = "region IN ('O''Hara', '50%_off', 'North') AND odate >= DATE '2024-06-01' AND amt < 900.00 "
        + "AND (status = 'NEW' OR (id <= 100 AND region IS NOT NULL))";
    try (Connection c = db()) {
      WorkerPushDown.Plan p = WorkerPushDown.plan(d, new ScanRequest("main", "orders",
          List.of("order_id", "region", "amount"), filters, null));
      TableInputSql.Wrapped w = TableInputSql.wrap(AUTHOR_SQL, SourceDialect.DUCKDB, p.read());
      long expected = count(c, "SELECT id, region, amt FROM orders WHERE " + expectedWhere, List.of());
      assertTrue(expected > 10, "test data must match some rows");
      assertEquals(expected, count(c, w.sql(), w.binds()), w.sql());
      assertTrue(w.binds().contains(java.sql.Date.valueOf(LocalDate.of(2024, 6, 1))), w.binds().toString());
      assertFalse(w.sql().contains("O'Hara"), "values are bound, never spliced: " + w.sql());

      // LIKE prefix with wildcard characters in the value, NULL comparisons, an empty IN
      WorkerPushDown.Plan like = WorkerPushDown.plan(d, new ScanRequest("main", "orders", List.of("region"),
          List.of(new PushedFilter("region", Op.LIKE_PREFIX, List.of("50%_"))), null));
      TableInputSql.Wrapped wl = TableInputSql.wrap(AUTHOR_SQL, SourceDialect.DUCKDB, like.read());
      assertEquals(count(c, "SELECT region FROM orders WHERE region = '50%_off'", List.of()),
          count(c, wl.sql(), wl.binds()), wl.sql());
      List<Object> nullValue = new ArrayList<>();
      nullValue.add(null);
      WorkerPushDown.Plan nulls = WorkerPushDown.plan(d, new ScanRequest("main", "orders", List.of("region"),
          List.of(new PushedFilter("region", Op.EQ, nullValue)), null));
      TableInputSql.Wrapped wn = TableInputSql.wrap(AUTHOR_SQL, SourceDialect.DUCKDB, nulls.read());
      assertEquals(0, count(c, wn.sql(), wn.binds()));

      // limit
      WorkerPushDown.Plan lim = WorkerPushDown.plan(d, new ScanRequest("main", "orders", List.of("order_id"),
          List.of(new PushedFilter("status", Op.EQ, List.of("NEW"))), 7L));
      TableInputSql.Wrapped wlim = TableInputSql.wrap(AUTHOR_SQL, SourceDialect.DUCKDB, lim.read());
      assertTrue(wlim.limitPushed());
      assertEquals(7, count(c, wlim.sql(), wlim.binds()));
    }
  }

  @Test
  void dialects() {
    WorkerPushDown.SourceRead r = new WorkerPushDown.SourceRead("S", StepKind.TABLE_INPUT, List.of("a]b", "c"),
        List.of(new PushedFilter("c", Op.EQ, List.of(1L))), 10L, Map.of());
    assertEquals("SELECT TOP 10 [a]]b], [c] FROM (\nselect 1\n) hds_src WHERE [c] = ?",
        TableInputSql.wrap("select 1", SourceDialect.forDatabaseType("MSSQLNATIVE"), r).sql());
    assertEquals("SELECT `a]b`, `c` FROM (\nselect 1\n) hds_src WHERE `c` = ? LIMIT 10",
        TableInputSql.wrap("select 1", SourceDialect.forDatabaseType("MYSQL"), r).sql());
    assertEquals("SELECT \"a]b\", \"c\" FROM (\nselect 1\n) hds_src WHERE \"c\" = ? FETCH FIRST 10 ROWS ONLY",
        TableInputSql.wrap("select 1", SourceDialect.forDatabaseType("ORACLE"), r).sql());
    TableInputSql.Wrapped unknown = TableInputSql.wrap("select 1", SourceDialect.forDatabaseType("SOMETHING"), r);
    assertFalse(unknown.limitPushed());
    assertFalse(unknown.sql().contains("10"));
  }
}
