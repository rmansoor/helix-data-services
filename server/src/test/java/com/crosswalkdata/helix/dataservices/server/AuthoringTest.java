package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.ws.rs.core.Response;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** CWDI-500: Studio Pipelines' data service panel on the server: check, test, publish, unpublish, usage. */
class AuthoringTest {

  static final String PIPELINE = "/public/sales/orders.ktr";
  static final String KTR = "<transformation><order>"
      + "<hop><from>Read orders</from><to>Rename</to><enabled>Y</enabled></hop>"
      + "<hop><from>Rename</from><to>Total</to><enabled>Y</enabled></hop>"
      + "<hop><from>Total</from><to>Output</to><enabled>Y</enabled></hop></order>"
      + "<step><name>Read orders</name><type>TableInput</type></step>"
      + "<step><name>Rename</name><type>SelectValues</type><fields><field><name>id</name><rename>order_id</rename>"
      + "</field><field><name>region</name></field><field><name>qty</name></field><field><name>price</name></field>"
      + "</fields></step>"
      + "<step><name>Total</name><type>Calculator</type><calculation><field_name>total</field_name>"
      + "<field_a>qty</field_a><field_b>price</field_b></calculation></step>"
      + "<step><name>Output</name><type>Dummy</type></step></transformation>";

  /** As Studio Pipelines sends it: the step's fields with the pipeline's type names, and the source's fields. */
  static final String DRAFT = "{\"pipeline\":\"" + PIPELINE + "\",\"step\":\"Output\",\"project\":\"sales\","
      + "\"name\":\"orders\",\"description\":\"Orders with totals\",\"fields\":["
      + "{\"name\":\"order_id\",\"type\":\"Integer\",\"length\":9,\"precision\":0},"
      + "{\"name\":\"region\",\"type\":\"String\",\"length\":20},"
      + "{\"name\":\"total\",\"type\":\"Number\",\"length\":12,\"precision\":2}],"
      + "\"declared\":{\"order_id\":\"INTEGER\"},"
      + "\"sourceFields\":{\"Read orders\":[\"id\",\"region\",\"qty\",\"price\"]}";

  @TempDir Path dir;
  FakeServer server;
  ServiceCatalog catalog;
  final List<QueryHistory.Entry> history = new ArrayList<>();
  final List<String> runs = new ArrayList<>();
  DataServicesAuthoringResource resource;
  static final ObjectMapper JSON = new ObjectMapper();

  @BeforeEach
  void setUp() {
    server = new FakeServer(dir.resolve("plugin"), dir.resolve("repo"));
    catalog = new ServiceCatalog(new RepositoryDefinitionStore(server.repository(), server),
        new ProjectList(List.of("sales")));
    catalog.build();
    catalog.onChange(new PublishAudit(server));
    server.pipelines.put(PIPELINE, new HelixServer.PipelineFile(PIPELINE, "1.4", KTR.getBytes(StandardCharsets.UTF_8)));
    // ann builds pipelines; bob may only read this one; admin manages data services and may change it
    server.permissions.put("ann", Set.of(PlatformAccess.QUERY, Authoring.EXECUTE));
    server.permissions.put("bob", Set.of(PlatformAccess.QUERY, Authoring.EXECUTE));
    server.permissions.put("noexec", Set.of(PlatformAccess.QUERY));
    server.permissions.put("admin", Set.of(PlatformAccess.QUERY, PlatformAccess.ADMIN, Authoring.EXECUTE));
    server.writable.put("ann", Set.of(PIPELINE));
    server.writable.put("noexec", Set.of(PIPELINE));
    server.writable.put("admin", Set.of(PIPELINE));
    server.readable.put("bob", Set.of(PIPELINE));
    QueryHistory h = new QueryHistory() {
      @Override public void record(Entry e) { history.add(e); }
      @Override public List<Entry> read(Instant f, Instant t, String u, int l) { return history; }
    };
    Authoring.Runner runner = (draft, sql, user, maxRows, timeout) -> {
      runs.add(user + " " + draft.definition().qualifiedName() + "@" + draft.definition().pipeline().version() + " "
          + QueryContext.isDraft(draft) + " " + maxRows);
      return new Authoring.TestRun("OK", null, List.of("region", "n"), List.of("Utf8", "Int(64, true)"),
          List.of(List.of("EU", 3), List.of("US", 2)), false, "-- plan", 4, 0, 12, 8, 2, List.of());
    };
    Authoring authoring = new Authoring(server, catalog, new RepositoryDefinitionStore(server.repository(), server),
        runner, () -> h, () -> { }, Clock.systemUTC());
    resource = new DataServicesAuthoringResource(() -> server, () -> authoring);
    server.audits.clear();
  }

  JsonNode ok(Response r) throws Exception {
    assertEquals(200, r.getStatus(), String.valueOf(r.getEntity()));
    return JSON.readTree((String) r.getEntity());
  }

  JsonNode refused(Response r, int status, String code) throws Exception {
    assertEquals(status, r.getStatus(), String.valueOf(r.getEntity()));
    JsonNode n = JSON.readTree((String) r.getEntity());
    assertEquals(code, n.path("error").asText(), n.toString());
    return n;
  }

  @Test
  void checkGivesTypesLineageAndWarningsAndWritesNothing() throws Exception {
    JsonNode c = ok(server.asUser("ann", () -> resource.check(DRAFT + "}")));
    assertEquals("sales.orders", c.path("service").asText());
    assertEquals("1.4", c.path("version").asText(), "the latest saved version is what a publish pins");
    assertEquals("/public/sales/orders.hds", c.path("definition").asText());
    assertEquals("INTEGER", c.path("columns").get(0).path("type").asText());
    assertTrue(c.path("lineage").get(0).path("transparent").asBoolean(), c.toString());
    assertEquals("id", c.path("lineage").get(0).path("sourceField").asText());
    assertFalse(c.path("lineage").get(2).path("transparent").asBoolean(), "total is computed");
    assertTrue(c.path("warnings").toString().contains("total"), c.toString());
    assertEquals("Read orders", c.path("pushDown").get(0).path("step").asText());
    assertTrue(catalog.list(null, null, e -> true).isEmpty());
    assertTrue(server.audits.isEmpty());
  }

  /** CWDI-658: a BigNumber with no scale (a Group by sum, as Studio Pipelines sends it) is checked as DOUBLE. */
  @Test
  void aNumberWithUnknownScaleIsCheckedAsDoubleWithAWarning() throws Exception {
    String draft = DRAFT.replace("{\"name\":\"total\",\"type\":\"Number\",\"length\":12,\"precision\":2}",
        "{\"name\":\"total\",\"type\":\"BigNumber\",\"length\":-1,\"precision\":-1}");
    assertNotEquals(DRAFT, draft);
    JsonNode c = ok(server.asUser("ann", () -> resource.check(draft + "}")));
    assertEquals("DOUBLE", c.path("columns").get(2).path("type").asText(), c.toString());
    assertTrue(c.path("warnings").toString().contains("total: the number's scale is unknown; DOUBLE is used"),
        c.toString());
    assertFalse(c.toString().contains("DECIMAL(38"), c.toString());
  }

  @Test
  void onlyAuthorsWhoMayChangeThePipelineCheckAndTest() throws Exception {
    refused(server.asUser("bob", () -> resource.check(DRAFT + "}")), 403, "HDS-PERMISSION");
    refused(server.asUser("bob", () -> resource.test(DRAFT + ",\"sql\":\"SELECT 1\"}")), 403, "HDS-PERMISSION");
    refused(server.asUser("noexec", () -> resource.test(DRAFT + ",\"sql\":\"SELECT 1\"}")), 403, "HDS-PERMISSION");
    refused(server.asUser("nobody", () -> resource.check(DRAFT + "}")), 403, "HDS-PERMISSION");
    refused(server.asUser("ann", () -> resource.check(DRAFT.replace(PIPELINE, "/home/eve/secret.ktr") + "}")), 404,
        "HDS-PIPELINE");
    refused(server.asUser("ann", () -> resource.check(DRAFT.replace("\"Output\"", "\"Gone\"") + "}")), 400,
        "HDS-STEP");
    refused(server.asUser("ann", () -> resource.check(DRAFT.replace("\"String\"", "\"Blob\"") + "}")), 400,
        "HDS-REQUEST");
    assertTrue(runs.isEmpty());
  }

  @Test
  void aTestRunsOnTheDraftForItsAuthorAndIsAuditedWithoutValues() throws Exception {
    String sql = "SELECT region, COUNT(*) AS n FROM orders WHERE region <> 'Secret' GROUP BY region";
    JsonNode t = ok(server.asUser("ann", () -> resource.test(DRAFT + ",\"sql\":" + JSON.writeValueAsString(sql)
        + ",\"maxRows\":5000}")));
    assertEquals("OK", t.path("outcome").asText());
    assertEquals(2, t.path("rows").size());
    assertEquals(List.of("ann sales.orders@1.4 true 100"), runs, "a draft, at most 100 rows");
    assertEquals(1, server.audits.size());
    String line = server.audits.get(0);
    assertTrue(line.startsWith("data-service-test OK ann | sales.orders@1.4 (draft) | outcome=OK rows=2 ms=12 "
        + "sql=sha256:"), line);
    assertFalse(line.contains("Secret"));
    assertTrue(catalog.list(null, null, e -> true).isEmpty(), "testing publishes nothing");
  }

  @Test
  void publishShowsWarningsFirstThenWritesAndAudits() throws Exception {
    refused(server.asUser("ann", () -> resource.publish(DRAFT + ",\"confirm\":true}")), 403, "HDS-PERMISSION");
    JsonNode first = ok(server.asUser("admin", () -> resource.publish(DRAFT + "}")));
    assertFalse(first.path("published").asBoolean());
    assertTrue(first.path("warnings").size() > 0);
    assertTrue(catalog.list(null, null, e -> true).isEmpty());

    JsonNode done = ok(server.asUser("admin", () -> resource.publish(DRAFT + ",\"confirm\":true}")));
    assertTrue(done.path("published").asBoolean());
    ServiceCatalog.Entry e = catalog.get("sales", "orders").orElseThrow();
    assertEquals("1.4", e.definition().pipeline().version());
    assertEquals("admin", e.definition().publishedBy());
    assertEquals("Read orders", e.definition().sources().get(0).step(), "the push-down plan is stored");
    assertEquals(List.of("data-service-publish OK admin | sales.orders@1.4 | published from " + PIPELINE
        + ", step Output; definition /public/sales/orders.hds"), server.audits);

    JsonNode listed = ok(server.asUser("bob", () -> resource.services(PIPELINE)));
    assertEquals("orders", listed.path("services").get(0).path("name").asText());
    refused(server.asUser("nobody", () -> resource.services(PIPELINE)), 403, "HDS-PERMISSION");
    server.permissions.put("eve", Set.of(PlatformAccess.QUERY));
    refused(server.asUser("eve", () -> resource.services(PIPELINE)), 404, "HDS-PIPELINE");

    JsonNode again = ok(server.asUser("admin", () -> resource.publish(DRAFT + "}")));
    assertTrue(again.path("replaces").asBoolean(), "the panel says a publish replaces the published one");
  }

  @Test
  void unpublishNeedsManageAndWriteAccess() throws Exception {
    ok(server.asUser("admin", () -> resource.publish(DRAFT + ",\"confirm\":true}")));
    server.audits.clear();
    refused(server.asUser("ann", () -> resource.unpublish("sales", "orders")), 403, "HDS-PERMISSION");
    server.permissions.put("other-admin", Set.of(PlatformAccess.QUERY, PlatformAccess.ADMIN));
    refused(server.asUser("other-admin", () -> resource.unpublish("sales", "orders")), 403, "HDS-PERMISSION");
    ok(server.asUser("admin", () -> resource.unpublish("sales", "orders")));
    assertTrue(catalog.get("sales", "orders").isEmpty());
    assertEquals(1, server.audits.size());
    assertTrue(server.audits.get(0).startsWith("data-service-unpublish OK admin | sales.orders@1.4"));
    refused(server.asUser("admin", () -> resource.unpublish("sales", "orders")), 404, "HDS-NOT-FOUND");
  }

  @Test
  void usageIsForThePublisherAndManagers() throws Exception {
    ok(server.asUser("admin", () -> resource.publish(DRAFT + ",\"confirm\":true}")));
    QueryHistory.Scan s = new QueryHistory.Scan("sales.orders", 10, true, null, List.of(), null, 0, "1.4");
    QueryHistory.Scan other = new QueryHistory.Scan("sales.other", 10, true, null, List.of(), null, 0, "1");
    Instant now = Instant.now();
    for (int i = 1; i <= 10; i++) {
      history.add(new QueryHistory.Entry(i, i <= 7 ? "carol" : "dave", now, 0, i * 10L, 5, "OK", null, "p", 0,
          List.of(s)));
    }
    history.add(new QueryHistory.Entry(11, "dave", now, 0, 5, 0, "HDS-BUSY", "all slots busy", null, 0, List.of(s)));
    history.add(new QueryHistory.Entry(12, "carol", now, 0, 5, 0, "OK", null, null, 0, List.of(other)));

    refused(server.asUser("ann", () -> resource.usage("sales", "orders", 7)), 403, "HDS-PERMISSION");
    JsonNode u = ok(server.asUser("admin", () -> resource.usage("sales", "orders", 7)));
    assertEquals(11, u.path("queries").asLong());
    assertEquals(50, u.path("p50Millis").asLong());
    assertEquals(100, u.path("p95Millis").asLong());
    assertTrue(u.path("cacheHitRate").isNull(), "no cache yet");
    assertEquals("carol", u.path("topCallers").get(0).path("user").asText());
    assertEquals(7, u.path("topCallers").get(0).path("queries").asLong());
    assertEquals(1, u.path("errors").path("HDS-BUSY").asLong());
    assertEquals(7, u.path("perDay").size());
    assertEquals(11, u.path("perDay").path(java.time.LocalDate.now(java.time.ZoneOffset.UTC).toString()).asLong());
  }

  @Test
  void theHitRateCountsScansOfTheServiceThatTheCacheCouldServe() throws Exception {
    ok(server.asUser("admin", () -> resource.publish(DRAFT + ",\"confirm\":true}")));
    Instant now = Instant.now();
    String[] how = {"miss", "hit", "shared", "hit", "off", null};
    for (int i = 0; i < how.length; i++) {
      history.add(new QueryHistory.Entry(i, "carol", now, 0, 5, 1, "OK", null, "p", 0, List.of(
          new QueryHistory.Scan("sales.orders", 1, true, null, List.of(), null, 0, "1.4", how[i]))));
    }
    JsonNode u = ok(server.asUser("admin", () -> resource.usage("sales", "orders", 7)));
    assertEquals(0.75, u.path("cacheHitRate").asDouble(), 1e-9, "3 of the 4 cacheable scans");
  }

  @Test
  void thePublisherAndManagersClearAServicesCacheAndItIsAudited() throws Exception {
    try (var allocator = new org.apache.arrow.memory.RootAllocator()) {
      var source = new DataServicesAdminResourceTest.ThreeRows();
      var cache = new com.crosswalkdata.helix.dataservices.engine.ResultCache(source,
          com.crosswalkdata.helix.dataservices.engine.ResultCache.Settings.defaults(dir.resolve("cache")), allocator,
          Clock.systemUTC());
      Authoring a = new Authoring(server, catalog, new RepositoryDefinitionStore(server.repository(), server),
          (d, sql, user, max, t) -> null, () -> null, () -> { }, Clock.systemUTC(), cache);
      resource = new DataServicesAuthoringResource(() -> server, () -> a);
      // published by ann, who may no longer publish: the publisher still clears their own service
      new com.crosswalkdata.helix.dataservices.catalog.Publisher(server.files, catalog, Clock.systemUTC())
          .publish(new com.crosswalkdata.helix.dataservices.catalog.Publisher.Request("sales", "ids", null,
              "/home/ann/ids.ktr", "1", "Output", List.of(new com.crosswalkdata.helix.dataservices.catalog
                  .PipelineField("id", com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType
                  .INTEGER, 9, 0, true)), Map.of(), List.of(), List.of(), null, "ann"));
      server.audits.clear();
      DataServicesAdminResourceTest.scan(cache, catalog, allocator, "ids");
      assertEquals(1, cache.stats().entries());

      refused(server.asUser("bob", () -> resource.clearCache("sales", "ids")), 403, "HDS-PERMISSION");
      refused(server.asUser("ann", () -> resource.clearCache("sales", null)), 400, "HDS-REQUEST");
      refused(server.asUser("ann", () -> resource.clearCache("sales", "nope")), 404, "HDS-NOT-FOUND");
      assertTrue(server.audits.isEmpty());
      assertEquals(1, ok(server.asUser("ann", () -> resource.clearCache("sales", "ids"))).path("entries").asInt());
      assertTrue(server.audits.get(0).startsWith("data-service-cache-clear OK ann | sales.ids | cleared the result "
          + "cache: 1 entry, "), server.audits.get(0));
      assertEquals(0, cache.stats().entries());
      assertEquals(0, ok(server.asUser("admin", () -> resource.clearCache("sales", "ids"))).path("entries").asInt());
      assertEquals(2, server.audits.size(), "an empty clear is still audited");
      cache.close();
    }
    // without a cache
    DataServicesAuthoringResource uncached = new DataServicesAuthoringResource(() -> server, () -> new Authoring(server,
        catalog, new RepositoryDefinitionStore(server.repository(), server), (d, sql, user, max, t) -> null,
        () -> null, () -> { }, Clock.systemUTC()));
    refused(server.asUser("admin", () -> uncached.clearCache("sales", "ids")), 409, "HDS-CACHE-OFF");
  }

  @Test
  void statusSaysWhatThePanelMayOffer() throws Exception {
    JsonNode a = ok(server.asUser("ann", () -> resource.status()));
    assertTrue(a.path("mayTest").asBoolean());
    assertFalse(a.path("mayPublish").asBoolean());
    assertEquals("main", a.path("defaultProject").asText());
    JsonNode m = ok(server.asUser("admin", () -> resource.status()));
    assertTrue(m.path("mayPublish").asBoolean());
    DataServicesAuthoringResource off = new DataServicesAuthoringResource(() -> server, () -> null);
    assertFalse(ok(server.asUser("ann", off::status)).path("running").asBoolean());
    refused(server.asUser("ann", () -> off.check(DRAFT + "}")), 409, "HDS-OFF");
  }

  /** An unexpected failure is answered as JSON (the panel shows it), not left to the platform's HTML error page. */
  @Test
  void anUnexpectedFailureIsAnsweredAsJsonWithoutItsDetails() throws Exception {
    server.failReading = new IllegalStateException("repository internals");
    Response r = server.asUser("ann", () -> resource.check(DRAFT + "}"));
    refused(r, 500, "HDS-INTERNAL");
    assertFalse(String.valueOf(r.getEntity()).contains("repository internals"));
  }

  // ------------------------------------------------------------------ CWDI-622: parameters and mappings

  static final String KTR_WITH_PARAMETERS = KTR.replace("<transformation>", "<transformation><info><parameters>"
      + "<parameter><name>REGION</name><default_value>EU</default_value><description/></parameter>"
      + "<parameter><name>SINCE</name><default_value/><description/></parameter>"
      + "</parameters></info>");

  static final String WITH_PARAMETERS = DRAFT
      + ",\"parameters\":[{\"name\":\"since\",\"type\":\"DATE\",\"pipelineParameter\":\"SINCE\","
      + "\"default\":\"2026-01-01\"}],"
      + "\"columnParameters\":[{\"column\":\"REGION\",\"pipelineParameter\":\"REGION\"}]";

  void parameterisedPipeline() {
    server.pipelines.put(PIPELINE, new HelixServer.PipelineFile(PIPELINE, "1.5",
        KTR_WITH_PARAMETERS.getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  void checkListsThePipelinesParametersAndTheDraftsMappings() throws Exception {
    JsonNode plain = ok(server.asUser("ann", () -> resource.check(DRAFT + "}")));
    assertEquals(0, plain.path("pipelineParameters").size());
    assertEquals(0, plain.path("columnParameters").size());

    parameterisedPipeline();
    JsonNode c = ok(server.asUser("ann", () -> resource.check(WITH_PARAMETERS + "}")));
    assertEquals("REGION", c.path("pipelineParameters").get(0).path("name").asText(), c.toString());
    assertEquals("EU", c.path("pipelineParameters").get(0).path("default").asText());
    assertTrue(c.path("pipelineParameters").get(1).path("default").isNull(), "SINCE has no default");
    assertEquals("region", c.path("columnParameters").get(0).path("column").asText(),
        "the column as the step spells it");
    assertEquals("REGION", c.path("columnParameters").get(0).path("pipelineParameter").asText());
    assertEquals("since", c.path("parameters").get(0).path("name").asText());
    assertEquals("DATE", c.path("parameters").get(0).path("type").asText());
    assertEquals("2026-01-01", c.path("parameters").get(0).path("default").asText());
  }

  @Test
  void publishStoresParametersAndMappingsAndAColumnFilterSetsThePipelineParameter() throws Exception {
    parameterisedPipeline();
    ok(server.asUser("admin", () -> resource.publish(WITH_PARAMETERS + ",\"confirm\":true}")));
    var def = catalog.get("sales", "orders").orElseThrow().definition();
    assertEquals(List.of(new com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition.ColumnParameter("region",
        "REGION")), def.columnParameters());
    assertEquals("SINCE", def.parameters().get(0).pipelineParameter());

    JsonNode listed = ok(server.asUser("admin", () -> resource.services(PIPELINE))).path("services").get(0);
    assertEquals("REGION", listed.path("columnParameters").get(0).path("pipelineParameter").asText(),
        "the panel shows the mappings again");
    assertEquals("since", listed.path("parameters").get(0).path("name").asText());

    // what a query then passes to the pipeline: the service parameter's value and the filtered column's value
    try (var engine = new com.crosswalkdata.helix.dataservices.engine.QueryEngine(catalog, (e, r, a) -> {
      throw new AssertionError("planning opens no source");
    }, com.crosswalkdata.helix.dataservices.engine.EngineSettings.defaults(dir.resolve("work")))) {
      var plan = engine.prepare("SELECT order_id FROM sales.orders WHERE region = 'West'", QueryContext.ALL);
      var request = plan.scans().get(0).request();
      assertEquals(Map.of("REGION", List.of("West")), request.parameters());
      assertEquals(Map.of("SINCE", "2026-01-01", "REGION", "West"),
          com.crosswalkdata.helix.dataservices.pushdown.WorkerPushDown.plan(def, request).parameterValues());
      var unfiltered = engine.prepare("SELECT order_id FROM sales.orders", QueryContext.ALL).scans().get(0).request();
      assertEquals(Map.of("SINCE", "2026-01-01"),
          com.crosswalkdata.helix.dataservices.pushdown.WorkerPushDown.plan(def, unfiltered).parameterValues(),
          "without a filter on region the pipeline's own default applies");
    }
  }

  @Test
  void parametersAndMappingsAreChecked() throws Exception {
    // the pipeline declares no parameters
    JsonNode none = refused(server.asUser("ann", () -> resource.check(WITH_PARAMETERS + "}")), 400, "HDS-PARAMETERS");
    assertTrue(none.path("message").asText().contains("declares none"), none.toString());

    parameterisedPipeline();
    String[][] bad = {
        {"\"pipelineParameter\":\"SINCE\"", "\"pipelineParameter\":\"UNTIL\"", "no parameter UNTIL"},
        {"{\"column\":\"REGION\",\"pipelineParameter\":\"REGION\"}",
            "{\"column\":\"REGION\",\"pipelineParameter\":\"TO\"}", "no parameter TO"},
        {"{\"column\":\"REGION\"", "{\"column\":\"country\"", "unknown column country"},
        {"{\"column\":\"REGION\",\"pipelineParameter\":\"REGION\"}",
            "{\"column\":\"REGION\",\"pipelineParameter\":\"REGION\"},"
                + "{\"column\":\"order_id\",\"pipelineParameter\":\"REGION\"}", "set by two columns"},
        {"\"default\":\"2026-01-01\"", "\"default\":\"yesterday\"", "does not fit DATE"},
        {"\"type\":\"DATE\"", "\"type\":\"TIMESTAMP\"", "can't be set from TIMESTAMP"},
    };
    for (String[] b : bad) {
      String draft = WITH_PARAMETERS.replace(b[0], b[1]);
      assertNotEquals(WITH_PARAMETERS, draft, b[0]);
      JsonNode r = refused(server.asUser("admin", () -> resource.publish(draft + ",\"confirm\":true}")), 400,
          "HDS-PARAMETERS");
      assertTrue(r.path("message").asText().contains(b[2]), b[2] + ": " + r);
    }
    refused(server.asUser("ann", () -> resource.check(WITH_PARAMETERS.replace("\"DATE\"", "\"BLOB\"") + "}")),
        400, "HDS-REQUEST");
    refused(server.asUser("ann", () -> resource.check(WITH_PARAMETERS.replace("\"since\"", "\"1since\"") + "}")),
        400, "HDS-NAME");
    assertTrue(catalog.list(null, null, e -> true).isEmpty());
  }
}
