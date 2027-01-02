package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.catalog.DefinitionStore;
import com.crosswalkdata.helix.dataservices.catalog.PipelineField;
import com.crosswalkdata.helix.dataservices.catalog.PublishException;
import com.crosswalkdata.helix.dataservices.catalog.Publisher;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.catalog.TypeMapping;
import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import com.crosswalkdata.helix.dataservices.pushdown.KtrGraph;
import com.crosswalkdata.helix.dataservices.pushdown.LineageAnalyzer;
import com.crosswalkdata.helix.dataservices.pushdown.WorkerPushDown;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * Studio Pipelines' side of data services (CWDI-500): an author marks a step as a service, checks its columns and
 * types, tests SQL on the unpublished draft, publishes it and sees its usage.
 *
 * <p>Who may do what:
 * <ul>
 *   <li>check and test a draft: "Query data services", write access to the pipeline and the server's Execute
 *       permission. The draft exists only for that one query: nothing else can see it (design section 10);</li>
 *   <li>publish and unpublish: "Manage data services" and write access to the pipeline;</li>
 *   <li>usage: "Manage data services", or the user who published the service.</li>
 *   <li>clearing the result cache of a service: the same as usage; audited as data-service-cache-clear.</li>
 * </ul>
 * The pipeline is always read as the signed-in user at its latest saved version, and that version is what a publish
 * pins. The columns come from the author's step, but the push-down analysis comes from the file itself.
 */
final class Authoring {

  static final String EXECUTE = "org.pentaho.repository.execute";
  static final String TEST = "data-service-test";
  static final int MAX_TEST_ROWS = 100;

  /**
   * What the author sends: the service as the panel shows it. {@code parameters} and {@code columnParameters}
   * (CWDI-622) set the pipeline's own parameters: a service parameter gives one a fixed value, a column mapping
   * passes a query's = or IN value on that column.
   */
  record Draft(String pipeline, String step, String project, String name, String description,
               List<PipelineField> fields, Map<String, TypeMapping.Declared> declared,
               Map<String, List<String>> sourceFields, ServiceDefinition.Cache cache, String onRowLimit,
               List<ServiceDefinition.Parameter> parameters, List<ServiceDefinition.ColumnParameter> columnParameters) {

    Draft(String pipeline, String step, String project, String name, String description, List<PipelineField> fields,
          Map<String, TypeMapping.Declared> declared, Map<String, List<String>> sourceFields,
          ServiceDefinition.Cache cache, String onRowLimit) {
      this(pipeline, step, project, name, description, fields, declared, sourceFields, cache, onRowLimit, null, null);
    }

    Draft(String pipeline, String step, String project, String name, String description, List<PipelineField> fields,
          Map<String, TypeMapping.Declared> declared, Map<String, List<String>> sourceFields,
          ServiceDefinition.Cache cache) {
      this(pipeline, step, project, name, description, fields, declared, sourceFields, cache, null);
    }
  }

  /**
   * The checked draft: its definition, where it would be written, and what the author should know;
   * {@code pipelineParameters} are the saved pipeline's own parameters and their defaults, which the service may set.
   */
  record Checked(ServiceDefinition definition, String path, List<String> warnings, boolean replaces,
                 Map<String, String> pipelineParameters) {}

  /** Runs a query on a draft (the engine). */
  interface Runner {
    TestRun run(ServiceCatalog.Entry draft, String sql, String user, int maxRows, Duration timeout);
  }

  /** One test query's result: rows (at most the asked number), the plan and the numbers. */
  record TestRun(String outcome, String message, List<String> columns, List<String> types, List<List<Object>> rows,
                 boolean more, String explain, long planMillis, long queueMillis, long runMillis, long rowsRead,
                 long rowsReturned, List<QueryHistory.Scan> scans) {}

  /** Usage of a published service over some days (CWDI-500 Usage tab). */
  record Usage(String service, int days, long queries, Map<String, Long> perDay, Long p50Millis, Long p95Millis,
               Double cacheHitRate, List<Map<String, Object>> topCallers, Map<String, Long> errors,
               List<Map<String, Object>> recentErrors) {}

  /** Refused, with an HTTP status and a Helix code. */
  static final class Refused extends RuntimeException {
    final int status;
    final String code;

    Refused(int status, String code, String message) {
      super(message);
      this.status = status;
      this.code = code;
    }
  }

  private final HelixServer server;
  private final ServiceCatalog catalog;
  private final DefinitionStore store;
  private final Runner runner;
  private final Supplier<QueryHistory> history;
  private final Runnable afterChange;
  private final Clock clock;
  private final com.crosswalkdata.helix.dataservices.engine.ResultCache cache;

  Authoring(HelixServer server, ServiceCatalog catalog, DefinitionStore store, Runner runner,
            Supplier<QueryHistory> history, Runnable afterChange, Clock clock) {
    this(server, catalog, store, runner, history, afterChange, clock, null);
  }

  Authoring(HelixServer server, ServiceCatalog catalog, DefinitionStore store, Runner runner,
            Supplier<QueryHistory> history, Runnable afterChange, Clock clock,
            com.crosswalkdata.helix.dataservices.engine.ResultCache cache) {
    this.cache = cache;
    this.server = server;
    this.catalog = catalog;
    this.store = store;
    this.runner = runner;
    this.history = history;
    this.afterChange = afterChange;
    this.clock = clock;
  }

  /** What the panel may offer this user. */
  Map<String, Object> status() {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("mayTest", server.isAllowed(PlatformAccess.QUERY) && server.isAllowed(EXECUTE));
    m.put("mayPublish", server.isAllowed(PlatformAccess.ADMIN));
    m.put("projects", catalog.projects().names());
    m.put("defaultProject", catalog.projects().names().isEmpty() ? "main" : catalog.projects().names().get(0));
    m.put("maxTestRows", MAX_TEST_ROWS);
    return m;
  }

  /** The services published from a pipeline, for the step badges; only for users who may read the pipeline. */
  List<Map<String, Object>> servicesOf(String pipeline) throws IOException {
    if (server.pipelineFile(pipeline).isEmpty()) throw notFound(pipeline);
    List<Map<String, Object>> out = new ArrayList<>();
    for (ServiceCatalog.Entry e : catalog.list(null, null, x -> x.definition().pipeline().path().equals(pipeline))) {
      Map<String, Object> m = DataServicesAdminResource.service(e);
      m.put("columnTypes", e.definition().columns().stream().map(c -> Map.of("name", c.name(),
          "type", c.type().toString(), "nullable", c.nullable())).toList());
      ServiceDefinition.Cache c = e.definition().cache() == null ? ServiceDefinition.Cache.DEFAULT
          : e.definition().cache();
      m.put("cache", Map.of("enabled", c.enabled(), "ttlSeconds", c.ttlSeconds()));
      m.put("onRowLimit", e.definition().cutsAtRowLimit() ? ServiceDefinition.CUT_AT_ROW_LIMIT : "fail");
      m.put("parameters", parameters(e.definition().parameters()));
      m.put("columnParameters", columnParameters(e.definition().columnParameters()));
      out.add(m);
    }
    out.sort(Comparator.comparing(m -> String.valueOf(m.get("name")), String.CASE_INSENSITIVE_ORDER));
    return out;
  }

  /** Checks a draft: columns and SQL types, the push-down analysis and its warnings. Writes nothing. */
  Checked check(Draft d) throws IOException {
    requireAuthor(d.pipeline());
    return prepare(d);
  }

  /** Runs SQL on the draft, as the author, never shared with anyone. Audited without values. */
  TestRun test(Draft d, String sql, int maxRows) throws IOException {
    requireAuthor(d.pipeline());
    if (!server.isAllowed(PlatformAccess.QUERY) || !server.isAllowed(EXECUTE)) {
      throw new Refused(403, "HDS-PERMISSION", "testing a data service needs the \"Query data services\" and "
          + "\"Execute\" permissions");
    }
    if (sql == null || sql.isBlank()) throw new Refused(400, "HDS-SQL", "the test needs a query");
    if (sql.length() > 100_000) throw new Refused(400, "HDS-SQL", "the query is longer than 100,000 characters");
    Checked c = prepare(d);
    ServiceCatalog.Entry draft = new ServiceCatalog.Entry(c.path(), QueryContext.DRAFT_STAMP + server.currentUser(),
        c.definition());
    int rows = Math.max(1, Math.min(MAX_TEST_ROWS, maxRows <= 0 ? MAX_TEST_ROWS : maxRows));
    TestRun r = runner.run(draft, sql, server.currentUser(), rows, Duration.ofSeconds(120));
    server.audit(TEST, "OK".equals(r.outcome()) ? HelixServer.AuditOutcome.OK : HelixServer.AuditOutcome.FAILED,
        server.currentUser(), c.definition().qualifiedName() + "@" + c.definition().pipeline().version() + " (draft)",
        "outcome=" + r.outcome() + " rows=" + r.rowsReturned() + " ms=" + r.runMillis() + " sql="
            + com.crosswalkdata.helix.dataservices.engine.HistoryRedaction.sqlHash(sql));
    return r;
  }

  /**
   * Publishes the draft at the pipeline's latest saved version. Without {@code confirm} nothing is written and the
   * warnings come back for the author to read first.
   */
  Map<String, Object> publish(Draft d, boolean confirm) throws IOException {
    requireAuthor(d.pipeline());
    if (!server.isAllowed(PlatformAccess.ADMIN)) {
      throw new Refused(403, "HDS-PERMISSION", "publishing needs the \"Manage data services\" permission");
    }
    Checked c = prepare(d);
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("service", c.definition().qualifiedName());
    out.put("version", c.definition().pipeline().version());
    out.put("definition", c.path());
    out.put("replaces", c.replaces());
    out.put("warnings", c.warnings());
    if (!confirm) {
      out.put("published", false);
      return out;
    }
    Publisher publisher = new Publisher(store, catalog, clock);
    String user = server.currentUser();
    try {
      PublishAudit.as(user, () -> publisher.publish(request(d, c.definition().pipeline().version(), user,
          c.definition().lineage(), c.definition().sources())));
    } catch (PublishException e) {
      throw new Refused(409, e.code(), e.getMessage());
    }
    afterChange.run();
    out.put("published", true);
    return out;
  }

  /** Unpublishes a service of a pipeline the user may change. */
  void unpublish(String project, String name) {
    if (!server.isAllowed(PlatformAccess.ADMIN)) {
      throw new Refused(403, "HDS-PERMISSION", "unpublishing needs the \"Manage data services\" permission");
    }
    ServiceCatalog.Entry e = catalog.get(project, name).orElseThrow(() ->
        new Refused(404, "HDS-NOT-FOUND", "no published service " + project + "." + name));
    if (!server.mayWrite(e.definition().pipeline().path())) {
      throw new Refused(403, "HDS-PERMISSION", "you may not change the pipeline " + e.definition().pipeline().path());
    }
    Publisher publisher = new Publisher(store, catalog, clock);
    PublishAudit.as(server.currentUser(), () -> publisher.unpublish(project, name));
    afterChange.run();
  }

  /** The published service, for its publisher or a manager only. */
  private ServiceCatalog.Entry ownService(String project, String name, String what) {
    ServiceCatalog.Entry e = catalog.get(project, name).orElseThrow(() ->
        new Refused(404, "HDS-NOT-FOUND", "no published service " + project + "." + name));
    String user = server.currentUser();
    if (!server.isAllowed(PlatformAccess.ADMIN) && (user == null || !user.equals(e.definition().publishedBy()))) {
      throw new Refused(403, "HDS-PERMISSION", what + " is for the service's publisher and \"Manage data services\"");
    }
    return e;
  }

  /**
   * Clears a published service's result cache, for its publisher or a manager (design 5.5), audited like the
   * administrators' clear.
   */
  Map<String, Object> clearCache(String project, String name) {
    ServiceCatalog.Entry e = ownService(project, name, "clearing the cache");
    var cleared = AdminActions.clear(cache, server, e.definition().project(), e.definition().name(),
        server.currentUser()).orElseThrow(() -> new Refused(409, "HDS-CACHE-OFF",
        "the result cache is off on this server (cache.enabled=false)"));
    return Map.of("entries", cleared.entries(), "bytes", cleared.bytes());
  }

  /** Usage from the query history: never values, which the history doesn't keep. */
  Usage usage(String project, String name, int days) {
    ServiceCatalog.Entry e = ownService(project, name, "usage");
    int d = Math.max(1, Math.min(90, days));
    String service = e.definition().qualifiedName();
    QueryHistory h = history.get();
    Instant to = clock.instant();
    List<QueryHistory.Entry> entries = h == null ? List.of()
        : h.read(to.minus(Duration.ofDays(d)), to, null, 100_000).stream()
            .filter(x -> x.scans().stream().anyMatch(s -> s.service().equalsIgnoreCase(service))).toList();
    Map<String, Long> perDay = new TreeMap<>();
    for (int i = d - 1; i >= 0; i--) perDay.put(LocalDate.ofInstant(to, ZoneOffset.UTC).minusDays(i).toString(), 0L);
    Map<String, Long> callers = new LinkedHashMap<>();
    Map<String, Long> callerErrors = new LinkedHashMap<>();
    Map<String, Long> errors = new TreeMap<>();
    List<Long> times = new ArrayList<>();
    List<Map<String, Object>> recent = new ArrayList<>();
    long fromCache = 0;
    long cacheable = 0;
    for (QueryHistory.Entry x : entries) {
      for (QueryHistory.Scan s : x.scans()) {
        if (!s.service().equalsIgnoreCase(service) || s.cache() == null) continue;
        if (s.cache().equals("hit") || s.cache().equals("shared")) fromCache++;
        if (!s.cache().equals("off")) cacheable++;
      }
      perDay.merge(LocalDate.ofInstant(x.started(), ZoneOffset.UTC).toString(), 1L, Long::sum);
      callers.merge(String.valueOf(x.user()), 1L, Long::sum);
      if ("OK".equals(x.outcome())) {
        times.add(x.millis());
      } else {
        errors.merge(x.outcome(), 1L, Long::sum);
        callerErrors.merge(String.valueOf(x.user()), 1L, Long::sum);
        if (recent.size() < 10) {
          Map<String, Object> r = new LinkedHashMap<>();
          r.put("started", x.started().toString());
          r.put("user", x.user());
          r.put("outcome", x.outcome());
          r.put("message", x.message());
          recent.add(r);
        }
      }
    }
    times.sort(Long::compare);
    List<Map<String, Object>> top = callers.entrySet().stream()
        .sorted(Map.Entry.<String, Long>comparingByValue().reversed()).limit(10)
        .map(c -> Map.<String, Object>of("user", c.getKey(), "queries", c.getValue(),
            "errors", callerErrors.getOrDefault(c.getKey(), 0L)))
        .toList();
    return new Usage(service, d, entries.size(), perDay, percentile(times, 50), percentile(times, 95),
        cacheable == 0 ? null : (double) fromCache / cacheable, top, errors, recent);
  }

  static Long percentile(List<Long> sorted, int p) {
    if (sorted.isEmpty()) return null;
    int i = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
    return sorted.get(Math.max(0, Math.min(sorted.size() - 1, i)));
  }

  // ------------------------------------------------------------------ the draft

  private void requireAuthor(String pipeline) throws IOException {
    if (pipeline == null || !pipeline.startsWith("/")) throw new Refused(400, "HDS-PIPELINE", "which pipeline?");
    if (server.pipelineFile(pipeline).isEmpty()) throw notFound(pipeline);
    if (!server.mayWrite(pipeline)) {
      throw new Refused(403, "HDS-PERMISSION", "you may not change the pipeline " + pipeline);
    }
  }

  private Checked prepare(Draft d) throws IOException {
    HelixServer.PipelineFile file = server.pipelineFile(d.pipeline()).orElseThrow(() -> notFound(d.pipeline()));
    if (file.version() == null) throw new Refused(409, "HDS-PIPELINE", "the pipeline has no saved version yet");
    if (d.fields() == null || d.fields().isEmpty()) throw new Refused(400, "HDS-COLUMNS", "the step has no fields");
    List<String> warnings = new ArrayList<>();
    List<ServiceDefinition.Lineage> lineage = List.of();
    List<ServiceDefinition.SourcePlan> sources = List.of();
    try {
      LineageAnalyzer.Result a = LineageAnalyzer.analyse(
          KtrGraph.read(file.content(), d.sourceFields() == null ? Map.of() : d.sourceFields()), d.step(),
          d.fields().stream().map(PipelineField::name).toList());
      lineage = a.lineage();
      sources = a.sources();
      warnings.addAll(a.warnings());
    } catch (IllegalArgumentException e) {
      throw new Refused(400, "HDS-STEP", "the saved pipeline has " + e.getMessage()
          + "; save the pipeline before testing or publishing");
    } catch (IOException e) {
      warnings.add("Nothing is pushed down: the pipeline file could not be analysed (" + e.getMessage() + ").");
    }
    Map<String, String> pipelineParameters = pipelineParameters(file, d);
    checkParameters(d, pipelineParameters);
    Publisher.Result r;
    try {
      r = new Publisher(store, catalog, clock).prepare(request(d, file.version(), server.currentUser(), lineage,
          sources));
    } catch (PublishException e) {
      throw new Refused(400, e.code(), e.getMessage());
    }
    checkMappedColumns(r.definition());
    List<String> all = new ArrayList<>(r.warnings());
    for (String w : warnings) if (!all.contains(w)) all.add(w);
    boolean replaces = catalog.get(r.definition().project(), r.definition().name()).isPresent();
    return new Checked(r.definition(), r.path(), List.copyOf(all), replaces, pipelineParameters);
  }

  /** The saved pipeline's parameters; unreadable only matters when the draft sets some. */
  private static Map<String, String> pipelineParameters(HelixServer.PipelineFile file, Draft d) {
    try {
      return KtrGraph.parameters(file.content());
    } catch (IOException e) {
      if (isEmpty(d.parameters()) && isEmpty(d.columnParameters())) return Map.of();
      throw new Refused(400, "HDS-PARAMETERS", "the pipeline's parameters could not be read (" + e.getMessage() + ")");
    }
  }

  /**
   * CWDI-622: every pipeline parameter the draft sets is declared in the saved pipeline, a column mapping's pipeline
   * parameter is set by that column alone, and a service parameter's type and default can be passed on.
   */
  private static void checkParameters(Draft d, Map<String, String> declared) {
    for (ServiceDefinition.Parameter p : d.parameters() == null ? List.<ServiceDefinition.Parameter>of()
        : d.parameters()) {
      String name = p.name() == null ? "" : p.name();
      if (p.pipelineParameter() == null || p.pipelineParameter().isBlank()) {
        throw badParameters("parameter " + name + " must name a pipeline parameter");
      }
      if (!declared.containsKey(p.pipelineParameter())) throw notDeclared(p.pipelineParameter(), declared);
      if (p.type() == null) throw badParameters("parameter " + name + " needs a type");
      if (!WorkerPushDown.settable(p.type())) {
        throw badParameters("parameter " + name + ": a pipeline parameter can't be set from " + p.type().sql());
      }
      if (p.defaultValue() != null) {
        try {
          WorkerPushDown.checkDefault(p.type(), p.defaultValue(), name);
        } catch (IllegalArgumentException e) {
          throw badParameters("the default of parameter " + name + " does not fit " + p.type().sql());
        }
      }
    }
    Map<String, String> byParameter = new LinkedHashMap<>();
    for (ServiceDefinition.ColumnParameter cp : d.columnParameters() == null
        ? List.<ServiceDefinition.ColumnParameter>of() : d.columnParameters()) {
      if (cp.column() == null || cp.column().isBlank()) throw badParameters("a parameter mapping needs a column");
      if (cp.pipelineParameter() == null || cp.pipelineParameter().isBlank()) {
        throw badParameters("the mapping for column " + cp.column() + " must name a pipeline parameter");
      }
      if (!declared.containsKey(cp.pipelineParameter())) throw notDeclared(cp.pipelineParameter(), declared);
      String before = byParameter.putIfAbsent(cp.pipelineParameter(), cp.column());
      if (before != null) {
        throw badParameters("pipeline parameter " + cp.pipelineParameter() + " is set by two columns (" + before
            + ", " + cp.column() + ")");
      }
    }
  }

  /** A mapped column's values are passed on as text: only types {@link WorkerPushDown#text} knows. */
  private static void checkMappedColumns(ServiceDefinition def) {
    for (ServiceDefinition.ColumnParameter cp : def.columnParameters()) {
      for (ServiceDefinition.Column c : def.columns()) {
        if (c.name().equals(cp.column()) && !WorkerPushDown.settable(c.type())) {
          throw badParameters("column " + c.name() + " is " + c.type().sql() + "; a pipeline parameter can't be set "
              + "from it");
        }
      }
    }
  }

  private static Refused badParameters(String message) {
    return new Refused(400, "HDS-PARAMETERS", message);
  }

  private static Refused notDeclared(String name, Map<String, String> declared) {
    return badParameters("the pipeline has no parameter " + name + (declared.isEmpty() ? " (it declares none)"
        : "; its parameters are " + String.join(", ", declared.keySet())));
  }

  private static boolean isEmpty(List<?> l) {
    return l == null || l.isEmpty();
  }

  static List<Map<String, Object>> parameters(List<ServiceDefinition.Parameter> list) {
    List<Map<String, Object>> out = new ArrayList<>();
    for (ServiceDefinition.Parameter p : list) {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("name", p.name());
      m.put("type", p.type() == null ? null : p.type().sql());
      m.put("pipelineParameter", p.pipelineParameter());
      m.put("default", p.defaultValue());
      out.add(m);
    }
    return out;
  }

  static List<Map<String, Object>> columnParameters(List<ServiceDefinition.ColumnParameter> list) {
    List<Map<String, Object>> out = new ArrayList<>();
    for (ServiceDefinition.ColumnParameter cp : list) {
      out.add(Map.of("column", cp.column(), "pipelineParameter", cp.pipelineParameter()));
    }
    return out;
  }

  private static Publisher.Request request(Draft d, String version, String user,
                                           List<ServiceDefinition.Lineage> lineage,
                                           List<ServiceDefinition.SourcePlan> sources) {
    return new Publisher.Request(d.project(), d.name(), d.description(), d.pipeline(), version, d.step(), d.fields(),
        d.declared() == null ? Map.of() : d.declared(), d.parameters() == null ? List.of() : d.parameters(), lineage,
        d.cache(), user, sources == null || sources.isEmpty() ? null : sources,
        isEmpty(d.columnParameters()) ? null : canonical(d.columnParameters(), d.fields()), d.onRowLimit());
  }

  /** Column names in mappings as the step spells them (names ignore case; the planner compares them exactly). */
  private static List<ServiceDefinition.ColumnParameter> canonical(List<ServiceDefinition.ColumnParameter> mappings,
                                                                  List<PipelineField> fields) {
    List<ServiceDefinition.ColumnParameter> out = new ArrayList<>();
    for (ServiceDefinition.ColumnParameter cp : mappings) {
      String column = cp.column();
      for (PipelineField f : fields == null ? List.<PipelineField>of() : fields) {
        if (f.name() != null && column != null && f.name().equalsIgnoreCase(column)) {
          column = f.name();
          break;
        }
      }
      out.add(new ServiceDefinition.ColumnParameter(column, cp.pipelineParameter()));
    }
    return out;
  }

  private static Refused notFound(String pipeline) {
    return new Refused(404, "HDS-PIPELINE", "there is no pipeline " + pipeline + ", or you may not read it");
  }

  static String lower(String s) {
    return s == null ? null : s.toLowerCase(Locale.ROOT);
  }
}
