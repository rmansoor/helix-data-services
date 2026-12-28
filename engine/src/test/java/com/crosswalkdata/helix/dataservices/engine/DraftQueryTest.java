package com.crosswalkdata.helix.dataservices.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.catalog.PipelineField;
import com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType;
import com.crosswalkdata.helix.dataservices.catalog.Publisher;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** CWDI-500: an author's unpublished service, queried from Studio Pipelines' Test tab only. */
class DraftQueryTest {

  @TempDir Path dir;
  Fixture fx;
  QueryEngine engine;
  BufferAllocator allocator;

  @BeforeEach
  void setUp() throws Exception {
    allocator = new RootAllocator();
    fx = new Fixture(dir, 1_000);
    engine = new QueryEngine(fx.catalog, fx.sources, EngineSettings.defaults(dir.resolve("work")).withSlots(2));
  }

  @AfterEach
  void tearDown() {
    engine.close();
    allocator.close();
  }

  /** A draft over the customers data, under a name nobody published. */
  ServiceCatalog.Entry draft(String name) {
    Publisher.Result r = fx.publisher.prepare(new Publisher.Request("main", name, null, "/home/ann/customers.hpl",
        "1.3", "Output", List.of(
            new PipelineField("customer_id", PipelineFieldType.INTEGER, 9, 0, true),
            new PipelineField("name", PipelineFieldType.STRING, 40, null, false),
            new PipelineField("segment", PipelineFieldType.STRING, 20, null, false),
            new PipelineField("country", PipelineFieldType.STRING, 2, null, false)),
        Map.of(), List.of(), List.of(), null, "ann"));
    return new ServiceCatalog.Entry(r.path(), QueryContext.DRAFT_STAMP + "ann", r.definition());
  }

  @Test
  void prepareWritesNothing() {
    long before = fx.catalog.version();
    draft("customers_draft");
    assertEquals(before, fx.catalog.version());
    assertTrue(fx.catalog.get("main", "customers_draft").isEmpty());
  }

  @Test
  void aDraftIsQueryableOnlyThroughItsContext() throws Exception {
    fx.data.put("customers_draft", GeneratedData.customers());
    ServiceCatalog.Entry d = draft("customers_draft");
    String sql = "SELECT segment, COUNT(*) AS n FROM customers_draft GROUP BY segment ORDER BY segment";
    EngineException e = assertThrows(EngineException.class, () -> engine.prepare(sql, QueryContext.ALL));
    assertEquals("HDS-SQL-VALIDATE", e.code());

    PlannedQuery p = engine.prepare(sql, QueryContext.ALL.withDraft(d));
    try (RunningQuery rq = engine.execute(p, List.of(), allocator, Duration.ZERO, 0, "ann")) {
      List<List<String>> rows = Fixture.read(rq.result());
      try (RunningQuery pub = engine.execute(engine.prepare(
          "SELECT segment, COUNT(*) AS n FROM customers GROUP BY segment ORDER BY segment", QueryContext.ALL),
          List.of(), allocator, Duration.ZERO, 0, "ann")) {
        assertEquals(Fixture.read(pub.result()), rows, "the draft reads the same data as the published service");
      }
    }
    // the draft never enters the plan cache: the next plain query still can't see it
    assertThrows(EngineException.class, () -> engine.prepare(sql, QueryContext.ALL));
  }

  @Test
  void aDraftTakesThePlaceOfThePublishedServiceOfTheSameName() throws Exception {
    // republishing customers with only two columns: the draft's columns win in the test query
    Publisher.Result r = fx.publisher.prepare(new Publisher.Request("main", "customers", null, "/public/customers.hpl",
        "2", "Output", List.of(new PipelineField("customer_id", PipelineFieldType.INTEGER, 9, 0, true),
            new PipelineField("name", PipelineFieldType.STRING, 40, null, false)),
        Map.of(), List.of(), List.of(), null, "ann"));
    ServiceCatalog.Entry d = new ServiceCatalog.Entry(r.path(), QueryContext.DRAFT_STAMP + "ann", r.definition());
    EngineException e = assertThrows(EngineException.class,
        () -> engine.prepare("SELECT segment FROM customers", QueryContext.ALL.withDraft(d)));
    assertEquals("HDS-SQL-VALIDATE", e.code());
    PlannedQuery p = engine.prepare("SELECT COUNT(*) FROM customers", QueryContext.ALL.withDraft(d));
    assertEquals("2", p.scans().get(0).service().definition().pipeline().version());
  }
}
