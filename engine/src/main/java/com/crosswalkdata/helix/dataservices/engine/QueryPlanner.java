package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.avatica.util.Quoting;
import org.apache.calcite.config.CalciteConnectionConfigImpl;
import org.apache.calcite.config.CalciteConnectionProperty;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.rel2sql.RelToSqlConverter;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlBasicTypeNameSpec;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlExplain;
import org.apache.calcite.sql.SqlExplainLevel;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.dialect.DuckDBSqlDialect;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.util.SqlString;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.calcite.sql.validate.SqlNameMatchers;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.sql2rel.RelFieldTrimmer;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.sql2rel.StandardConvertletTable;

/**
 * Parses, validates and plans SQL over the published services with Calcite, works out what each service scan can be
 * asked for (push-down), and renders the whole query as executor (DuckDB) SQL. Plans are cached per SQL text, default
 * project, visibility and catalog version.
 */
public final class QueryPlanner {

  /** The SQL catalog name; each project is a schema in it. */
  public static final String CATALOG = "helix";

  static final SqlParser.Config PARSER = SqlParser.config()
      .withConformance(SqlConformanceEnum.LENIENT)
      .withCaseSensitive(false)
      .withQuoting(Quoting.DOUBLE_QUOTE)
      .withUnquotedCasing(Casing.UNCHANGED)
      .withQuotedCasing(Casing.UNCHANGED);

  /** Calcite's DuckDB dialect, with one fix: CAST to VARCHAR must not carry a CHARACTER SET clause. */
  static final SqlDialect DIALECT = new DuckDBSqlDialect(DuckDBSqlDialect.DEFAULT_CONTEXT) {
    @Override
    public SqlNode getCastSpec(RelDataType type) {
      if (type.getSqlTypeName() == SqlTypeName.VARCHAR || type.getSqlTypeName() == SqlTypeName.CHAR) {
        return new SqlDataTypeSpec(new SqlBasicTypeNameSpec(SqlTypeName.VARCHAR, SqlParserPos.ZERO),
            SqlParserPos.ZERO);
      }
      return super.getCastSpec(type);
    }
  };

  private final ServiceCatalog catalog;
  private final Map<String, PlannedQuery> cache;
  private final AtomicLong plansBuilt = new AtomicLong();
  private final AtomicLong cacheHits = new AtomicLong();
  private volatile boolean pushDown = true;

  public QueryPlanner(ServiceCatalog catalog, int cacheSize) {
    this.catalog = catalog;
    this.cache = Collections.synchronizedMap(new LinkedHashMap<>(64, 0.75f, true) {
      @Override
      protected boolean removeEldestEntry(Map.Entry<String, PlannedQuery> e) {
        return size() > cacheSize;
      }
    });
  }

  /** Turns push-down off (for differential tests and benchmarks): every scan reads all columns and rows. */
  public QueryPlanner pushDown(boolean on) {
    this.pushDown = on;
    cache.clear();
    return this;
  }

  public long plansBuilt() {
    return plansBuilt.get();
  }

  public long cacheHits() {
    return cacheHits.get();
  }

  /** Plans a query, or returns the cached plan for the same text, project, visibility and catalog version. */
  public PlannedQuery plan(String sql, QueryContext ctx) {
    long version = catalog.version();
    if (!ctx.drafts().isEmpty()) return planUncached(sql, ctx, version); // a draft's plan is never shared
    String key = version + "\u0000" + ctx.defaultProject() + "\u0000" + ctx.visibilityKey() + "\u0000" + sql;
    PlannedQuery p = cache.get(key);
    if (p != null) {
      cacheHits.incrementAndGet();
      return p;
    }
    p = planUncached(sql, ctx, version);
    cache.put(key, p);
    return p;
  }

  // ------------------------------------------------------------------ schema over the catalog

  /** A project as a schema: the services the caller may see, looked up in the catalog on demand. */
  private final class ProjectSchema extends AbstractSchema {
    private final String project;
    private final QueryContext ctx;
    private Map<String, Table> tables;

    ProjectSchema(String project, QueryContext ctx) {
      this.project = project;
      this.ctx = ctx;
    }

    @Override
    protected synchronized Map<String, Table> getTableMap() {
      if (tables == null) {
        tables = new HashMap<>();
        for (ServiceCatalog.Entry e : catalog.list(project, null, ctx.visible())) {
          tables.put(e.definition().name(), new ServiceTable(e));
        }
        for (ServiceCatalog.Entry d : ctx.drafts()) {
          if (!d.definition().project().equalsIgnoreCase(project)) continue;
          tables.keySet().removeIf(n -> n.equalsIgnoreCase(d.definition().name()));
          tables.put(d.definition().name(), new ServiceTable(d));
        }
      }
      return tables;
    }
  }

  /** A published service as a Calcite table: only a typed row; Calcite never executes it. */
  static final class ServiceTable extends AbstractTable {
    final ServiceCatalog.Entry entry;

    ServiceTable(ServiceCatalog.Entry entry) {
      this.entry = entry;
    }

    String key() {
      return entry.definition().qualifiedName().toLowerCase(Locale.ROOT);
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory tf) {
      RelDataTypeFactory.Builder b = tf.builder();
      for (ServiceDefinition.Column c : entry.definition().columns()) {
        b.add(c.name(), ArrowTypes.relType(tf, c.type(), c.nullable()));
      }
      return b.build();
    }
  }

  // ------------------------------------------------------------------ plan

  private PlannedQuery planUncached(String sql, QueryContext ctx, long version) {
    long t0 = System.nanoTime();
    JavaTypeFactoryImpl typeFactory = new JavaTypeFactoryImpl(HelixTypeSystem.INSTANCE);
    CalciteSchema root = CalciteSchema.createRootSchema(false, false);
    SchemaPlus helix = root.plus().add(CATALOG, new AbstractSchema());
    for (String project : catalog.projects().names()) helix.add(project, new ProjectSchema(project, ctx));
    helix.add(InformationSchema.NAME, new InformationSchema(catalog, ctx, CATALOG));
    String defaultProject = catalog.projects().find(ctx.defaultProject());
    if (defaultProject == null) {
      throw new EngineException("HDS-SQL-VALIDATE", "unknown default project " + ctx.defaultProject());
    }

    Properties props = new Properties();
    props.setProperty(CalciteConnectionProperty.CASE_SENSITIVE.camelName(), "false");
    // names resolve as service, project.service or helix.project.service
    CalciteCatalogReader catalogReader = new CalciteCatalogReader(root, SqlNameMatchers.withCaseSensitive(false),
        List.of(List.of(CATALOG, defaultProject), List.of(CATALOG), List.of()), typeFactory,
        new CalciteConnectionConfigImpl(props)) { }; // the multi-path constructor is protected
    SqlValidator validator = SqlValidatorUtil.newValidator(SqlStdOperatorTable.instance(), catalogReader, typeFactory,
        SqlValidator.Config.DEFAULT.withConformance(SqlConformanceEnum.LENIENT).withIdentifierExpansion(true));

    SqlNode parsed;
    try {
      parsed = SqlParser.create(sql, PARSER).parseStmt();
    } catch (SqlParseException e) {
      SqlParserPos pos = e.getPos();
      int line = pos == null ? 0 : pos.getLineNum();
      int col = pos == null ? 0 : pos.getColumnNum();
      throw new EngineException("HDS-SQL-PARSE", firstLine(e.getMessage()), line, col, parseToken(e, sql, line, col),
          e);
    }
    boolean explain = false;
    if (parsed instanceof SqlExplain x) {
      explain = true;
      parsed = x.getExplicandum();
    }
    if (!parsed.isA(SqlKind.QUERY)) {
      throw new EngineException("HDS-SQL-VALIDATE", "only queries are allowed (SELECT, WITH, VALUES, set operations)",
          parsed.getParserPosition().getLineNum(), parsed.getParserPosition().getColumnNum(), null, null);
    }

    SqlNode validated;
    try {
      validated = validator.validate(parsed);
    } catch (CalciteContextException e) {
      String token = tokenAt(sql, e.getPosLine(), e.getPosColumn(), e.getEndPosLine(), e.getEndPosColumn());
      throw new EngineException("HDS-SQL-VALIDATE", firstLine(e.getMessage()), e.getPosLine(), e.getPosColumn(),
          token, e);
    } catch (RuntimeException e) {
      throw new EngineException("HDS-SQL-VALIDATE", firstLine(String.valueOf(e.getMessage())), e);
    }
    FunctionPolicy.check(validated, sql);
    RelDataType paramType = validator.getParameterRowType(validated);

    RexBuilder rexBuilder = new RexBuilder(typeFactory);
    RelOptCluster cluster = RelOptCluster.create(new HepPlanner(HepProgram.builder().build()), rexBuilder);
    SqlToRelConverter converter = new SqlToRelConverter((rowType, q, schemaPath, viewPath) -> {
      throw new UnsupportedOperationException("views");
    }, validator, catalogReader, cluster, StandardConvertletTable.INSTANCE,
        SqlToRelConverter.config().withTrimUnusedFields(true).withExpand(false));
    RelRoot relRoot = converter.convertQuery(validated, false, true);
    RelNode rel = relRoot.project();

    HepProgram program = new HepProgramBuilder()
        .addRuleCollection(List.of(
            CoreRules.FILTER_INTO_JOIN,
            CoreRules.JOIN_CONDITION_PUSH,
            CoreRules.FILTER_PROJECT_TRANSPOSE,
            CoreRules.FILTER_MERGE,
            CoreRules.FILTER_AGGREGATE_TRANSPOSE,
            CoreRules.PROJECT_MERGE,
            CoreRules.PROJECT_REMOVE,
            CoreRules.FILTER_REDUCE_EXPRESSIONS))
        .build();
    HepPlanner hep = new HepPlanner(program);
    hep.setRoot(rel);
    rel = hep.findBestExp();
    rel = new RelFieldTrimmer(validator, RelFactories.LOGICAL_BUILDER.create(cluster, catalogReader)).trim(rel);

    // push-down: one entry per scan occurrence, then one scan per service
    List<Occurrence> occurrences = new ArrayList<>();
    collectScans(rel, new ArrayList<>(), occurrences, rexBuilder, true);
    Map<String, List<Occurrence>> byService = new LinkedHashMap<>();
    for (Occurrence o : occurrences) byService.computeIfAbsent(o.table().key(), k -> new ArrayList<>()).add(o);
    List<PlannedQuery.ScanPlan> scans = new ArrayList<>();
    Map<String, String> relationNames = new LinkedHashMap<>();
    int n = 0;
    for (List<Occurrence> group : byService.values()) {
      ServiceTable t = group.get(0).table();
      String relation = "hds_s" + (n++) + "_" + t.entry.definition().name().toLowerCase(Locale.ROOT);
      relationNames.put(t.key(), relation);
      scans.add(merge(t, relation, group));
    }

    // the whole query for the executor; service scans become the registered relations
    HelixRelToSql toSql = new HelixRelToSql(relationNames);
    SqlNode out = toSql.visitRoot(rel).asStatement();
    SqlString rendered = out.toSqlString(DIALECT);
    List<Integer> paramOrder = rendered.getDynamicParameters() == null ? List.of() : rendered.getDynamicParameters();
    RelDataType resultType = relRoot.validatedRowType;
    String duckSql = with(scans, toSql.metadata.values()) + castToDeclaredTypes(rendered.getSql(), resultType);
    String logical = RelOptUtil.toString(rel, SqlExplainLevel.EXPPLAN_ATTRIBUTES);
    plansBuilt.incrementAndGet();
    return new PlannedQuery(sql, duckSql, paramOrder, paramType, resultType, scans, logical, explain, version,
        System.nanoTime() - t0);
  }

  /**
   * A service used more than once in a query is read once: its stream is registered under {@code sourceRelation} and
   * a MATERIALIZED CTE named {@code relation} reads it inside the same statement, so cancel and the memory limit
   * cover it (CWDI-489 design change 3; the spike's temp-table copy could not be cancelled).
   */
  static String with(List<PlannedQuery.ScanPlan> scans, java.util.Collection<InformationSchema.MetadataTable> meta) {
    List<String> ctes = new ArrayList<>();
    for (PlannedQuery.ScanPlan s : scans) {
      if (!s.readOnce()) continue;
      ctes.add(s.relation() + " AS MATERIALIZED (SELECT * FROM " + s.sourceRelation() + ")");
    }
    ctes.addAll(InformationSchema.ctes(meta));
    return ctes.isEmpty() ? "" : "WITH " + String.join(", ", ctes) + "\n";
  }

  /** Renders service scans as the relations registered for this query. Public: Calcite dispatches reflectively. */
  public static final class HelixRelToSql extends RelToSqlConverter {
    private final Map<String, String> relationNames;
    /** The information_schema views the query reads, rendered as constant relations. */
    final Map<String, InformationSchema.MetadataTable> metadata = new LinkedHashMap<>();

    public HelixRelToSql(Map<String, String> relationNames) {
      super(DIALECT);
      this.relationNames = relationNames;
    }

    @Override
    public Result visit(TableScan e) {
      InformationSchema.MetadataTable m = e.getTable().unwrap(InformationSchema.MetadataTable.class);
      if (m != null) {
        metadata.put(m.relation(), m);
        return result(new SqlIdentifier(m.relation(), SqlParserPos.ZERO), ImmutableList.of(Clause.FROM), e, null);
      }
      ServiceTable t = e.getTable().unwrap(ServiceTable.class);
      String relation = relationNames.get(t.key());
      return result(new SqlIdentifier(relation, SqlParserPos.ZERO), ImmutableList.of(Clause.FROM), e, null);
    }
  }

  /**
   * Wraps the query so the executor returns exactly the types the planner reported (for example SUM(BIGINT) is HUGEINT
   * in DuckDB but BIGINT here). Catalog, prepared-statement metadata and results then always agree.
   */
  static String castToDeclaredTypes(String inner, RelDataType rowType) {
    List<RelDataTypeField> fields = rowType.getFieldList();
    StringBuilder sel = new StringBuilder("SELECT ");
    StringBuilder cols = new StringBuilder();
    for (int i = 0; i < fields.size(); i++) {
      if (i > 0) {
        sel.append(", ");
        cols.append(", ");
      }
      cols.append("c").append(i);
      sel.append("CAST(c").append(i).append(" AS ").append(ArrowTypes.duckType(fields.get(i).getType()))
          .append(") AS \"").append(fields.get(i).getName().replace("\"", "\"\"")).append('"');
    }
    return sel + "\nFROM (" + inner + ") AS hds_result(" + cols + ")";
  }

  // ------------------------------------------------------------------ errors

  static String firstLine(String s) {
    if (s == null) return "";
    int nl = s.indexOf('\n');
    return (nl < 0 ? s : s.substring(0, nl)).trim();
  }

  private static final Pattern NEAR = Pattern.compile("near the keyword '([^']+)'|Encountered \"([^\"]+)\"");

  private static String parseToken(SqlParseException e, String sql, int line, int col) {
    Matcher m = NEAR.matcher(String.valueOf(e.getMessage()));
    if (m.find()) return (m.group(1) != null ? m.group(1) : m.group(2)).trim();
    return tokenAt(sql, line, col, line, col);
  }

  static String tokenAt(String sql, int line, int col, int endLine, int endCol) {
    if (line <= 0 || col <= 0) return null;
    String[] lines = sql.split("\n", -1);
    if (line > lines.length) return null;
    String l = lines[line - 1];
    if (col > l.length()) return null;
    int start = col - 1;
    int end;
    if (endLine == line && endCol >= col) {
      end = Math.min(endCol, l.length());
    } else {
      end = start;
      while (end < l.length() && (Character.isLetterOrDigit(l.charAt(end)) || l.charAt(end) == '_')) end++;
      if (end == start) end = start + 1;
    }
    return l.substring(start, end);
  }

  // ------------------------------------------------------------------ push-down

  private record Occurrence(ServiceTable table, Set<String> columns, List<ScanRequest.PushedFilter> filters,
                            Long limit, List<String> notPushed, boolean rootRowForRow,
                            Map<String, List<Object>> parameters) {}

  private void collectScans(RelNode node, List<RelNode> ancestors, List<Occurrence> out, RexBuilder rb,
                            boolean topLevel) {
    if (node instanceof TableScan scan) {
      if (scan.getTable().unwrap(InformationSchema.MetadataTable.class) != null) return; // constant rows, no scan
      out.add(analyse(scan, ancestors, rb, topLevel));
      return;
    }
    // scans inside sub-queries (IN, EXISTS, scalar) are analysed on their own
    node.accept(new RexShuttle() {
      @Override
      public RexNode visitSubQuery(RexSubQuery sq) {
        collectScans(sq.rel, new ArrayList<>(), out, rb, false);
        return sq;
      }
    });
    for (RelNode input : node.getInputs()) {
      List<RelNode> a = new ArrayList<>(ancestors.size() + 1);
      a.add(node);
      a.addAll(ancestors);
      collectScans(input, a, out, rb, topLevel);
    }
  }

  /** Walks up from the scan through row-for-row nodes (Project, Filter) and collects what the source can do. */
  private Occurrence analyse(TableScan scan, List<RelNode> ancestors, RexBuilder rb, boolean topLevel) {
    ServiceTable table = scan.getTable().unwrap(ServiceTable.class);
    List<String> names = scan.getRowType().getFieldNames();
    if (!pushDown) {
      return new Occurrence(table, new LinkedHashSet<>(names), List.of(), null, List.of("push-down turned off"),
          false, Map.of());
    }
    boolean reachedRoot = true;
    int[] map = new int[names.size()];
    for (int i = 0; i < map.length; i++) map[i] = i;
    Set<String> columns = null;
    List<ScanRequest.PushedFilter> filters = new ArrayList<>();
    List<String> notPushed = new ArrayList<>();
    Long limit = null;
    boolean allPushed = true;
    boolean first = true;
    for (RelNode a : ancestors) {
      if (a instanceof Project p) {
        if (first) {
          columns = new LinkedHashSet<>();
          for (int i : RelOptUtil.InputFinder.bits(p.getProjects(), null)) columns.add(names.get(i));
        }
        int[] next = new int[p.getProjects().size()];
        for (int i = 0; i < next.length; i++) {
          next[i] = p.getProjects().get(i) instanceof RexInputRef r ? map[r.getIndex()] : -1;
        }
        map = next;
      } else if (a instanceof Filter f) {
        for (RexNode c : RelOptUtil.conjunctions(RexUtil.expandSearch(rb, null, f.getCondition()))) {
          ScanRequest.PushedFilter pf = toPushed(c, map, names);
          if (pf != null) {
            filters.add(pf);
          } else {
            allPushed = false;
            notPushed.add(c + " (not supported at the source)");
          }
        }
      } else if (a instanceof Sort s && s.getCollation().getFieldCollations().isEmpty() && s.fetch != null) {
        if (!allPushed) {
          notPushed.add("LIMIT (a filter above the source is not pushed)");
        } else if (s.fetch instanceof RexLiteral lf && (s.offset == null || s.offset instanceof RexLiteral)) {
          long off = s.offset == null ? 0 : ((RexLiteral) s.offset).getValueAs(Long.class);
          limit = lf.getValueAs(Long.class) + off;
        } else {
          notPushed.add("LIMIT (not a literal)");
        }
        reachedRoot = false;
        break;
      } else {
        if (a instanceof Sort s && s.fetch != null) notPushed.add("top-N LIMIT with ORDER BY (planned for 1.2)");
        reachedRoot = false;
        break;
      }
      first = false;
    }
    if (columns == null) columns = new LinkedHashSet<>(names);
    // column-to-parameter mappings: a top-level = or IN on the column also sets the pipeline parameter
    Map<String, List<Object>> parameters = new LinkedHashMap<>();
    for (ServiceDefinition.ColumnParameter cp : table.entry.definition().columnParameters()) {
      for (ScanRequest.PushedFilter f : filters) {
        if (cp.column().equals(f.column()) && (f.op() == ScanRequest.Op.EQ || f.op() == ScanRequest.Op.IN)
            && !f.values().contains(null)) {
          parameters.put(cp.pipelineParameter(), f.values());
        }
      }
    }
    // only transparent columns (lineage) may be filtered at the source
    Set<String> opaque = new LinkedHashSet<>();
    for (ServiceDefinition.Lineage l : table.entry.definition().lineage()) if (!l.transparent()) opaque.add(l.column());
    if (!opaque.isEmpty()) {
      List<ScanRequest.PushedFilter> kept = new ArrayList<>();
      for (ScanRequest.PushedFilter f : filters) {
        if (f.columns().stream().anyMatch(opaque::contains)) {
          notPushed.add(f + " (column is computed by the pipeline)");
        } else {
          kept.add(f);
        }
      }
      if (kept.size() < filters.size()) {
        limit = null;
        allPushed = false;
      }
      filters = kept;
    }
    return new Occurrence(table, columns, filters, limit, notPushed, topLevel && reachedRoot && allPushed, parameters);
  }

  private static ScanRequest.PushedFilter toPushed(RexNode c, int[] map, List<String> names) {
    // a bare BOOLEAN column, or NOT of one, is col = TRUE / col = FALSE
    if (c instanceof RexInputRef && c.getType().getSqlTypeName() == SqlTypeName.BOOLEAN) {
      String col = column(c, map, names);
      return col == null ? null : new ScanRequest.PushedFilter(col, ScanRequest.Op.EQ, List.of(Boolean.TRUE));
    }
    if (c instanceof RexCall not && not.getKind() == SqlKind.NOT && not.getOperands().get(0) instanceof RexInputRef r
        && r.getType().getSqlTypeName() == SqlTypeName.BOOLEAN) {
      String col = column(r, map, names);
      return col == null ? null : new ScanRequest.PushedFilter(col, ScanRequest.Op.EQ, List.of(Boolean.FALSE));
    }
    if (!(c instanceof RexCall call)) return null;
    SqlKind k = call.getKind();
    switch (k) {
      case IS_NULL, IS_NOT_NULL -> {
        String col = column(call.getOperands().get(0), map, names);
        return col == null ? null : new ScanRequest.PushedFilter(col,
            k == SqlKind.IS_NULL ? ScanRequest.Op.IS_NULL : ScanRequest.Op.IS_NOT_NULL, List.of());
      }
      case EQUALS, NOT_EQUALS, LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL -> {
        RexNode l = call.getOperands().get(0);
        RexNode r = call.getOperands().get(1);
        String col = column(l, map, names);
        Object v = value(r);
        RexNode colRef = l;
        SqlKind op = k;
        if (col == null) {
          col = column(r, map, names);
          v = value(l);
          colRef = r;
          op = k.reverse();
        }
        if (col == null || v == NOT_A_VALUE) return null;
        // CWDI-616: a bound value is pushed only where the workers write such a value as a literal, as with literals
        if (v instanceof ScanRequest.Param && !takesBoundValue(colRef.getType().getSqlTypeName())) return null;
        ScanRequest.Op o = switch (op) {
          case EQUALS -> ScanRequest.Op.EQ;
          case NOT_EQUALS -> ScanRequest.Op.NE;
          case LESS_THAN -> ScanRequest.Op.LT;
          case LESS_THAN_OR_EQUAL -> ScanRequest.Op.LE;
          case GREATER_THAN -> ScanRequest.Op.GT;
          default -> ScanRequest.Op.GE;
        };
        return new ScanRequest.PushedFilter(col, o, Collections.singletonList(v));
      }
      case OR -> { // pushed only as a whole: every branch must be pushable
        List<ScanRequest.PushedFilter> branches = new ArrayList<>();
        for (RexNode o : call.getOperands()) {
          ScanRequest.PushedFilter b = toPushed(o, map, names);
          if (b == null) return null;
          branches.add(b);
        }
        String col = branches.get(0).column();
        boolean sameColumnEquals = col != null && branches.stream()
            .allMatch(b -> b.op() == ScanRequest.Op.EQ && col.equals(b.column()));
        if (sameColumnEquals) { // col = a OR col = b ... -> IN
          List<Object> values = new ArrayList<>();
          branches.forEach(b -> values.add(b.values().get(0)));
          return new ScanRequest.PushedFilter(col, ScanRequest.Op.IN, values);
        }
        return ScanRequest.PushedFilter.or(branches);
      }
      case AND -> { // inside an OR branch
        List<ScanRequest.PushedFilter> terms = new ArrayList<>();
        for (RexNode o : call.getOperands()) {
          ScanRequest.PushedFilter t = toPushed(o, map, names);
          if (t == null) return null;
          terms.add(t);
        }
        return ScanRequest.PushedFilter.and(terms);
      }
      case LIKE -> {
        String col = column(call.getOperands().get(0), map, names);
        Object v = value(call.getOperands().get(1));
        if (col == null || call.getOperands().size() != 2 || !(v instanceof String p)) return null;
        String prefix = p.substring(0, Math.max(0, p.length() - 1));
        if (!p.endsWith("%") || prefix.contains("%") || prefix.contains("_")) return null;
        return new ScanRequest.PushedFilter(col, ScanRequest.Op.LIKE_PREFIX, List.of(prefix));
      }
      default -> {
        return null;
      }
    }
  }

  private static final Object NOT_A_VALUE = new Object();

  /**
   * The column types whose bound values may go to the source: the same kinds {@link #value} accepts as literals (text,
   * whole and decimal numbers, DATE, BOOLEAN). TIME and TIMESTAMP values stay with the engine, which applies them.
   */
  static boolean takesBoundValue(SqlTypeName t) {
    return switch (t) {
      case CHAR, VARCHAR, TINYINT, SMALLINT, INTEGER, BIGINT, DECIMAL, DOUBLE, FLOAT, REAL, DATE, BOOLEAN -> true;
      default -> false;
    };
  }

  private static String column(RexNode n, int[] map, List<String> names) {
    if (n instanceof RexInputRef r && map[r.getIndex()] >= 0) return names.get(map[r.getIndex()]);
    return null;
  }

  private static Object value(RexNode n) {
    if (n instanceof RexCall c && c.getKind() == SqlKind.CAST && c.getOperands().get(0) instanceof RexLiteral) {
      n = c.getOperands().get(0); // a literal widened by the validator
    }
    if (n instanceof RexDynamicParam p) return new ScanRequest.Param(p.getIndex());
    if (n instanceof RexLiteral l) {
      if (l.isNull()) return null;
      return switch (l.getType().getSqlTypeName()) {
        case CHAR, VARCHAR -> l.getValueAs(String.class);
        case TINYINT, SMALLINT, INTEGER, BIGINT -> l.getValueAs(Long.class);
        case DECIMAL, DOUBLE, FLOAT, REAL -> l.getValueAs(BigDecimal.class);
        case DATE -> l.getValueAs(Integer.class);
        case BOOLEAN -> l.getValueAs(Boolean.class);
        default -> NOT_A_VALUE;
      };
    }
    return NOT_A_VALUE;
  }

  /** One scan per service: column union; filters only if every reference has the same ones; no limit if shared. */
  private static PlannedQuery.ScanPlan merge(ServiceTable t, String relation, List<Occurrence> group) {
    Set<String> cols = new LinkedHashSet<>();
    group.forEach(o -> cols.addAll(o.columns()));
    List<String> ordered = new ArrayList<>();
    for (ServiceDefinition.Column c : t.entry.definition().columns()) if (cols.contains(c.name())) ordered.add(c.name());
    if (ordered.isEmpty() && !t.entry.definition().columns().isEmpty()) {
      // SELECT 1 FROM s, COUNT(*) without a filter: the executor needs a relation with at least one column
      ordered.add(t.entry.definition().columns().get(0).name());
    }
    List<String> notPushed = new ArrayList<>();
    group.forEach(o -> notPushed.addAll(o.notPushed()));
    List<ScanRequest.PushedFilter> filters = group.get(0).filters();
    Long limit = group.get(0).limit();
    if (group.size() > 1) {
      boolean same = group.stream().allMatch(o -> o.filters().equals(group.get(0).filters()));
      if (!same) {
        notPushed.add("filters differ between the " + group.size() + " references; none pushed");
        filters = List.of();
      }
      limit = null;
    }
    Map<String, List<Object>> parameters = group.get(0).parameters();
    if (group.size() > 1 && !group.stream().allMatch(o -> o.parameters().equals(group.get(0).parameters()))) {
      notPushed.add("pipeline parameters differ between the " + group.size() + " references; none set");
      parameters = Map.of();
    }
    ServiceDefinition d = t.entry.definition();
    String source = group.size() > 1 ? relation + "_src" : relation;
    boolean rootRowForRow = group.size() == 1 && group.get(0).rootRowForRow();
    return new PlannedQuery.ScanPlan(t.entry, relation, source,
        new ScanRequest(d.project(), d.name(), ordered, filters, limit, parameters), group.size(), notPushed,
        rootRowForRow);
  }
}
