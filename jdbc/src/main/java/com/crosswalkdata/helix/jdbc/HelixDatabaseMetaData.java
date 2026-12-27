package com.crosswalkdata.helix.jdbc;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.RowIdLifetime;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.arrow.driver.jdbc.ArrowFlightJdbcVectorSchemaRootResultSet;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.sql.FlightSqlColumnMetadata;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Text;

/**
 * Database metadata. Catalogs, projects (JDBC schemas), services (tables), their columns and the server's types come
 * from the server's Flight SQL metadata calls, filtered by the caller's rights there; the result sets have the
 * columns JDBC defines. Every capability answer is listed here on purpose (see {@link #TRUE} and {@link #FALSE}):
 * a method nobody decided on fails loudly instead of answering by default.
 */
final class HelixDatabaseMetaData implements InvocationHandler {

  /** Capabilities Helix Data Services has. */
  static final Set<String> TRUE = Set.of(
      "allTablesAreSelectable", "isReadOnly", "nullPlusNonNullIsNull", "supportsColumnAliasing",
      "supportsTableCorrelationNames", "supportsExpressionsInOrderBy", "supportsOrderByUnrelated",
      "supportsGroupBy", "supportsGroupByUnrelated", "supportsGroupByBeyondSelect", "supportsLikeEscapeClause",
      "supportsNonNullableColumns", "supportsMinimumSQLGrammar", "supportsCoreSQLGrammar",
      "supportsANSI92EntryLevelSQL", "supportsOuterJoins", "supportsFullOuterJoins", "supportsLimitedOuterJoins",
      "isCatalogAtStart", "supportsSchemasInDataManipulation", "supportsSubqueriesInComparisons",
      "supportsSubqueriesInExists", "supportsSubqueriesInIns", "supportsSubqueriesInQuantifieds",
      "supportsCorrelatedSubqueries", "supportsUnion", "supportsUnionAll", "storesMixedCaseIdentifiers",
      "storesMixedCaseQuotedIdentifiers",
      // NULL sorts as the highest value: last in ASC, first in DESC (Calcite's default; HelixDriverTest checks it)
      "nullsAreSortedHigh");

  /** Capabilities it hasn't: no writes, no transactions, no procedures, forward-only results. */
  static final Set<String> FALSE = Set.of(
      "allProceduresAreCallable", "nullsAreSortedAtEnd", "nullsAreSortedLow", "nullsAreSortedAtStart",
      "usesLocalFiles", "usesLocalFilePerTable", "supportsMixedCaseIdentifiers", "storesUpperCaseIdentifiers",
      "storesLowerCaseIdentifiers", "supportsMixedCaseQuotedIdentifiers", "storesUpperCaseQuotedIdentifiers",
      "storesLowerCaseQuotedIdentifiers", "supportsAlterTableWithAddColumn", "supportsAlterTableWithDropColumn",
      "supportsConvert", "supportsDifferentTableCorrelationNames", "supportsMultipleResultSets",
      "supportsMultipleTransactions", "supportsExtendedSQLGrammar", "supportsANSI92IntermediateSQL",
      "supportsANSI92FullSQL", "supportsIntegrityEnhancementFacility", "supportsSchemasInProcedureCalls",
      "supportsSchemasInTableDefinitions", "supportsSchemasInIndexDefinitions",
      "supportsSchemasInPrivilegeDefinitions", "supportsCatalogsInDataManipulation",
      "supportsCatalogsInProcedureCalls", "supportsCatalogsInTableDefinitions", "supportsCatalogsInIndexDefinitions",
      "supportsCatalogsInPrivilegeDefinitions", "supportsPositionedDelete", "supportsPositionedUpdate",
      "supportsSelectForUpdate", "supportsStoredProcedures", "supportsOpenCursorsAcrossCommit",
      "supportsOpenCursorsAcrossRollback", "supportsOpenStatementsAcrossCommit",
      "supportsOpenStatementsAcrossRollback", "doesMaxRowSizeIncludeBlobs", "supportsTransactions",
      "supportsDataDefinitionAndDataManipulationTransactions", "supportsDataManipulationTransactionsOnly",
      "dataDefinitionCausesTransactionCommit", "dataDefinitionIgnoredInTransactions", "supportsBatchUpdates",
      "supportsSavepoints", "supportsNamedParameters", "supportsMultipleOpenResults", "supportsGetGeneratedKeys",
      "locatorsUpdateCopy", "supportsStatementPooling", "supportsStoredFunctionsUsingCallSyntax",
      "autoCommitFailureClosesAllResultSets", "generatedKeyAlwaysReturned", "supportsRefCursors",
      "supportsSharding",
      // with arguments: no update, insert or delete is ever visible or detected, there being none
      "ownUpdatesAreVisible", "ownDeletesAreVisible", "ownInsertsAreVisible", "othersUpdatesAreVisible",
      "othersDeletesAreVisible", "othersInsertsAreVisible", "updatesAreDetected", "deletesAreDetected",
      "insertsAreDetected");

  private final HelixConnection connection;
  private final BufferAllocator allocator;
  private final DatabaseMetaData proxy;
  private Map<String, Object> serverInfo;
  private String catalog;

  HelixDatabaseMetaData(HelixConnection connection) {
    this.connection = connection;
    this.allocator = connection.allocator;
    this.proxy = (DatabaseMetaData) Proxy.newProxyInstance(HelixDatabaseMetaData.class.getClassLoader(),
        new Class<?>[] {DatabaseMetaData.class}, this);
  }

  DatabaseMetaData proxy() {
    return proxy;
  }

  @Override
  public Object invoke(Object p, Method m, Object[] a) throws Throwable {
    String n = m.getName();
    switch (n) {
      case "hashCode":
        return System.identityHashCode(p);
      case "equals":
        return p == a[0];
      case "toString":
        return "HelixDatabaseMetaData(" + connection.url.display() + ")";
      case "unwrap": {
        Class<?> c = (Class<?>) a[0];
        if (c.isInstance(p)) return p;
        throw new SQLException("not a wrapper for " + c.getName(), "HY000");
      }
      case "isWrapperFor":
        return ((Class<?>) a[0]).isInstance(p);
      case "getConnection":
        return (Connection) connection;
      default:
        break;
    }
    connection.checkOpen();
    if (m.getReturnType() == boolean.class) {
      if (TRUE.contains(n)) return true;
      if (FALSE.contains(n)) return false;
      return switch (n) {
        case "supportsResultSetType" -> (Integer) a[0] == ResultSet.TYPE_FORWARD_ONLY;
        case "supportsResultSetConcurrency" -> (Integer) a[0] == ResultSet.TYPE_FORWARD_ONLY
            && (Integer) a[1] == ResultSet.CONCUR_READ_ONLY;
        case "supportsResultSetHoldability" -> (Integer) a[0] == ResultSet.CLOSE_CURSORS_AT_COMMIT;
        case "supportsTransactionIsolationLevel" -> (Integer) a[0] == Connection.TRANSACTION_NONE;
        case "supportsConvert" -> false; // supportsConvert(int, int): no CONVERT function
        default -> throw new SQLException("DatabaseMetaData." + n + " has no answer in this driver", "HY000");
      };
    }
    try {
      return answer(n, a);
    } catch (FlightRuntimeException e) {
      throw Errors.of(e);
    }
  }

  private Object answer(String n, Object[] a) throws SQLException {
    switch (n) {
      // ---------------------------------------------------------------- who and what
      case "getURL": return connection.url.display();
      case "getUserName": {
        String u = connection.url.option("user");
        return u != null ? u : null;
      }
      case "getDatabaseProductName": return info().getOrDefault("name", "Helix Data Services");
      case "getDatabaseProductVersion": return info().getOrDefault("version", "");
      case "getDatabaseMajorVersion": return HelixDriver.majorMinor(String.valueOf(info().getOrDefault("version", "0")))[0];
      case "getDatabaseMinorVersion": return HelixDriver.majorMinor(String.valueOf(info().getOrDefault("version", "0")))[1];
      case "getDriverName": return "Helix JDBC driver";
      case "getDriverVersion": return HelixDriver.VERSION;
      case "getDriverMajorVersion": return HelixDriver.majorMinor(HelixDriver.VERSION)[0];
      case "getDriverMinorVersion": return HelixDriver.majorMinor(HelixDriver.VERSION)[1];
      case "getJDBCMajorVersion": return 4;
      case "getJDBCMinorVersion": return 2;
      // ---------------------------------------------------------------- SQL dialect
      case "getIdentifierQuoteString": return "\"";
      case "getSQLKeywords": return "";
      case "getNumericFunctions", "getStringFunctions", "getSystemFunctions", "getTimeDateFunctions": return "";
      case "getSearchStringEscape": return "\\";
      case "getExtraNameCharacters": return "";
      case "getSchemaTerm": return "project";
      case "getProcedureTerm": return "procedure";
      case "getCatalogTerm": return "catalog";
      case "getCatalogSeparator": return ".";
      case "getSQLStateType": return DatabaseMetaData.sqlStateSQL;
      case "getRowIdLifetime": return RowIdLifetime.ROWID_UNSUPPORTED;
      case "getDefaultTransactionIsolation": return Connection.TRANSACTION_NONE;
      case "getResultSetHoldability": return ResultSet.CLOSE_CURSORS_AT_COMMIT;
      case "getMaxLogicalLobSize": return 0L;
      default:
        break;
    }
    if (n.startsWith("getMax")) return 0; // no fixed limit, or not known: JDBC's 0
    return switch (n) {
      case "getCatalogs" -> catalogs();
      case "getSchemas" -> schemas(a == null ? null : (String) a[0], a == null ? null : (String) a[1]);
      case "getTableTypes" -> tableTypes();
      case "getTables" -> tables((String) a[0], (String) a[1], (String) a[2], (String[]) a[3]);
      case "getColumns" -> columns((String) a[0], (String) a[1], (String) a[2], (String) a[3]);
      case "getTypeInfo" -> typeInfo();
      case "getPrimaryKeys" -> empty(PRIMARY_KEYS);
      case "getImportedKeys", "getExportedKeys", "getCrossReference" -> empty(KEYS);
      case "getIndexInfo" -> empty(INDEX_INFO);
      case "getBestRowIdentifier" -> empty(BEST_ROW);
      case "getVersionColumns" -> empty(VERSION_COLUMNS);
      case "getTablePrivileges" -> empty(TABLE_PRIVILEGES);
      case "getColumnPrivileges" -> empty(COLUMN_PRIVILEGES);
      case "getProcedures" -> empty(PROCEDURES);
      case "getProcedureColumns" -> empty(PROCEDURE_COLUMNS);
      case "getFunctions" -> empty(FUNCTIONS);
      case "getFunctionColumns" -> empty(FUNCTION_COLUMNS);
      case "getUDTs" -> empty(UDTS);
      case "getSuperTypes" -> empty(SUPER_TYPES);
      case "getSuperTables" -> empty(SUPER_TABLES);
      case "getAttributes" -> empty(ATTRIBUTES);
      case "getPseudoColumns" -> empty(PSEUDO_COLUMNS);
      case "getClientInfoProperties" -> empty(CLIENT_INFO);
      default -> throw new SQLException("DatabaseMetaData." + n + " has no answer in this driver", "HY000");
    };
  }

  // ------------------------------------------------------------------ from the server

  private Map<String, Object> info() throws SQLException {
    if (serverInfo == null) {
      Map<String, Object> m = new HashMap<>();
      FlightInfo fi = connection.sql.getSqlInfo(new FlightSql.SqlInfo[] {
          FlightSql.SqlInfo.FLIGHT_SQL_SERVER_NAME, FlightSql.SqlInfo.FLIGHT_SQL_SERVER_VERSION},
          connection.metadataOptions());
      for (Map<String, Object> row : rows(fi)) {
        Object id = row.get("info_name");
        Object v = row.get("value");
        long code = id instanceof Number num ? num.longValue() : -1;
        if (code == FlightSql.SqlInfo.FLIGHT_SQL_SERVER_NAME_VALUE) m.put("name", String.valueOf(v));
        if (code == FlightSql.SqlInfo.FLIGHT_SQL_SERVER_VERSION_VALUE) m.put("version", String.valueOf(v));
      }
      serverInfo = m;
    }
    return serverInfo;
  }

  String catalogName() throws SQLException {
    if (catalog == null) {
      try {
        List<Map<String, Object>> rows = rows(connection.sql.getCatalogs(connection.metadataOptions()));
        catalog = rows.isEmpty() ? "" : String.valueOf(rows.get(0).get("catalog_name"));
      } catch (FlightRuntimeException e) {
        throw Errors.of(e);
      }
    }
    return catalog.isEmpty() ? null : catalog;
  }

  /** Every row of a metadata answer, by column name; text as String. */
  private List<Map<String, Object>> rows(FlightInfo info) throws SQLException {
    List<Map<String, Object>> out = new ArrayList<>();
    for (FlightEndpoint e : info.getEndpoints()) {
      try (FlightStream s = connection.sql.getStream(e.getTicket(), connection.metadataOptions())) {
        while (s.next()) {
          VectorSchemaRoot r = s.getRoot();
          for (int i = 0; i < r.getRowCount(); i++) {
            Map<String, Object> row = new LinkedHashMap<>();
            for (FieldVector v : r.getFieldVectors()) {
              Object o = v.getObject(i);
              row.put(v.getName(), o instanceof Text t ? t.toString() : o);
            }
            out.add(row);
          }
        }
      } catch (FlightRuntimeException x) {
        throw Errors.of(x);
      } catch (Exception x) {
        throw Errors.of(x);
      }
    }
    return out;
  }

  private ResultSet catalogs() throws SQLException {
    List<Object[]> out = new ArrayList<>();
    for (Map<String, Object> r : rows(connection.sql.getCatalogs(connection.metadataOptions()))) {
      out.add(new Object[] {r.get("catalog_name")});
    }
    return result(CATALOGS, out);
  }

  private ResultSet schemas(String cat, String pattern) throws SQLException {
    List<Object[]> out = new ArrayList<>();
    for (Map<String, Object> r : rows(connection.sql.getSchemas(cat, pattern, connection.metadataOptions()))) {
      out.add(new Object[] {r.get("db_schema_name"), r.get("catalog_name")});
    }
    out.sort((x, y) -> String.valueOf(x[1]).compareTo(String.valueOf(y[1])) != 0
        ? String.valueOf(x[1]).compareTo(String.valueOf(y[1])) : String.valueOf(x[0]).compareTo(String.valueOf(y[0])));
    return result(SCHEMAS, out);
  }

  private ResultSet tableTypes() throws SQLException {
    List<Object[]> out = new ArrayList<>();
    for (Map<String, Object> r : rows(connection.sql.getTableTypes(connection.metadataOptions()))) {
      out.add(new Object[] {r.get("table_type")});
    }
    return result(TABLE_TYPES, out);
  }

  private List<Map<String, Object>> serverTables(String cat, String schema, String table, String[] types,
                                                 boolean withSchema) throws SQLException {
    return rows(connection.sql.getTables(cat, schema, table, types == null ? null : List.of(types), withSchema,
        connection.metadataOptions()));
  }

  private ResultSet tables(String cat, String schema, String table, String[] types) throws SQLException {
    List<Object[]> out = new ArrayList<>();
    for (Map<String, Object> r : serverTables(cat, schema, table, types, false)) {
      out.add(new Object[] {r.get("catalog_name"), r.get("db_schema_name"), r.get("table_name"),
          r.get("table_type"), null, null, null, null, null, null});
    }
    return result(TABLES, out);
  }

  private ResultSet columns(String cat, String schema, String table, String column) throws SQLException {
    Pattern like = like(column);
    List<Object[]> out = new ArrayList<>();
    for (Map<String, Object> r : serverTables(cat, schema, table, null, true)) {
      Object bytes = r.get("table_schema");
      if (!(bytes instanceof byte[] b)) continue;
      Schema s = Schema.deserializeMessage(ByteBuffer.wrap(b));
      int position = 0;
      for (Field f : s.getFields()) {
        position++;
        if (like != null && !like.matcher(f.getName()).matches()) continue;
        int type = ArrowJdbcTypes.jdbcType(f);
        int size = ArrowJdbcTypes.precision(f);
        boolean numeric = type == Types.TINYINT || type == Types.SMALLINT || type == Types.INTEGER
            || type == Types.BIGINT || type == Types.DECIMAL || type == Types.REAL || type == Types.DOUBLE;
        Integer octets = type == Types.VARCHAR || type == Types.VARBINARY
            ? (size >= Integer.MAX_VALUE / 4 ? Integer.MAX_VALUE : size * 4) : null;
        String remarks = f.getMetadata() == null ? null : f.getMetadata().get("ARROW:FLIGHT:SQL:REMARKS");
        out.add(new Object[] {
            r.get("catalog_name"), r.get("db_schema_name"), r.get("table_name"), f.getName(), type,
            Parameters.typeName(f), size, null, ArrowJdbcTypes.hasScale(f) ? ArrowJdbcTypes.scale(f) : null,
            numeric ? 10 : null, f.isNullable() ? DatabaseMetaData.columnNullable : DatabaseMetaData.columnNoNulls,
            remarks, null, null, null, octets, position, f.isNullable() ? "YES" : "NO", null, null, null, null,
            autoIncrement(f) ? "YES" : "NO", "NO"});
      }
    }
    return result(COLUMNS, out);
  }

  private static boolean autoIncrement(Field f) {
    Boolean b = new FlightSqlColumnMetadata(f.getMetadata()).isAutoIncrement();
    return b != null && b;
  }

  private ResultSet typeInfo() throws SQLException {
    List<Object[]> out = new ArrayList<>();
    for (Map<String, Object> r : rows(connection.sql.getXdbcTypeInfo(connection.metadataOptions()))) {
      Object params = r.get("create_params");
      String create = params instanceof List<?> l ? String.join(",", l.stream().map(String::valueOf).toList())
          : params == null ? null : String.valueOf(params);
      out.add(new Object[] {
          r.get("type_name"), intOf(r.get("data_type")), intOf(r.get("column_size")), r.get("literal_prefix"),
          r.get("literal_suffix"), create, shortOf(r.get("nullable")), r.get("case_sensitive"),
          shortOf(r.get("searchable")), r.get("unsigned_attribute"), r.get("fixed_prec_scale"),
          r.get("auto_increment"), r.get("local_type_name"), shortOf(r.get("minimum_scale")),
          shortOf(r.get("maximum_scale")), intOf(r.get("sql_data_type")), intOf(r.get("datetime_subcode")),
          intOf(r.get("num_prec_radix"))});
    }
    out.sort((x, y) -> Integer.compare(x[1] == null ? 0 : (Integer) x[1], y[1] == null ? 0 : (Integer) y[1]));
    return result(TYPE_INFO, out);
  }

  private static Integer intOf(Object o) {
    return o instanceof Number n ? n.intValue() : null;
  }

  private static Short shortOf(Object o) {
    return o instanceof Number n ? n.shortValue() : null;
  }

  /** A JDBC LIKE pattern (% _ and \ as escape) as a regular expression; null matches everything. */
  static Pattern like(String pattern) {
    if (pattern == null || pattern.equals("%")) return null;
    StringBuilder b = new StringBuilder();
    for (int i = 0; i < pattern.length(); i++) {
      char c = pattern.charAt(i);
      if (c == '\\' && i + 1 < pattern.length()) b.append(Pattern.quote(String.valueOf(pattern.charAt(++i))));
      else if (c == '%') b.append(".*");
      else if (c == '_') b.append('.');
      else b.append(Pattern.quote(String.valueOf(c)));
    }
    return Pattern.compile(b.toString(), Pattern.DOTALL);
  }

  // ------------------------------------------------------------------ result sets with JDBC's columns

  /** Column kinds: S text, I int, H short, B boolean. */
  private static String[][] cols(String... spec) {
    String[][] out = new String[spec.length][];
    for (int i = 0; i < spec.length; i++) out[i] = spec[i].split(":");
    return out;
  }

  static final String[][] CATALOGS = cols("TABLE_CAT:S");
  static final String[][] SCHEMAS = cols("TABLE_SCHEM:S", "TABLE_CATALOG:S");
  static final String[][] TABLE_TYPES = cols("TABLE_TYPE:S");
  static final String[][] TABLES = cols("TABLE_CAT:S", "TABLE_SCHEM:S", "TABLE_NAME:S", "TABLE_TYPE:S", "REMARKS:S",
      "TYPE_CAT:S", "TYPE_SCHEM:S", "TYPE_NAME:S", "SELF_REFERENCING_COL_NAME:S", "REF_GENERATION:S");
  static final String[][] COLUMNS = cols("TABLE_CAT:S", "TABLE_SCHEM:S", "TABLE_NAME:S", "COLUMN_NAME:S",
      "DATA_TYPE:I", "TYPE_NAME:S", "COLUMN_SIZE:I", "BUFFER_LENGTH:I", "DECIMAL_DIGITS:I", "NUM_PREC_RADIX:I",
      "NULLABLE:I", "REMARKS:S", "COLUMN_DEF:S", "SQL_DATA_TYPE:I", "SQL_DATETIME_SUB:I", "CHAR_OCTET_LENGTH:I",
      "ORDINAL_POSITION:I", "IS_NULLABLE:S", "SCOPE_CATALOG:S", "SCOPE_SCHEMA:S", "SCOPE_TABLE:S",
      "SOURCE_DATA_TYPE:H", "IS_AUTOINCREMENT:S", "IS_GENERATEDCOLUMN:S");
  static final String[][] TYPE_INFO = cols("TYPE_NAME:S", "DATA_TYPE:I", "PRECISION:I", "LITERAL_PREFIX:S",
      "LITERAL_SUFFIX:S", "CREATE_PARAMS:S", "NULLABLE:H", "CASE_SENSITIVE:B", "SEARCHABLE:H",
      "UNSIGNED_ATTRIBUTE:B", "FIXED_PREC_SCALE:B", "AUTO_INCREMENT:B", "LOCAL_TYPE_NAME:S", "MINIMUM_SCALE:H",
      "MAXIMUM_SCALE:H", "SQL_DATA_TYPE:I", "SQL_DATETIME_SUB:I", "NUM_PREC_RADIX:I");
  static final String[][] PRIMARY_KEYS = cols("TABLE_CAT:S", "TABLE_SCHEM:S", "TABLE_NAME:S", "COLUMN_NAME:S",
      "KEY_SEQ:H", "PK_NAME:S");
  static final String[][] KEYS = cols("PKTABLE_CAT:S", "PKTABLE_SCHEM:S", "PKTABLE_NAME:S", "PKCOLUMN_NAME:S",
      "FKTABLE_CAT:S", "FKTABLE_SCHEM:S", "FKTABLE_NAME:S", "FKCOLUMN_NAME:S", "KEY_SEQ:H", "UPDATE_RULE:H",
      "DELETE_RULE:H", "FK_NAME:S", "PK_NAME:S", "DEFERRABILITY:H");
  static final String[][] INDEX_INFO = cols("TABLE_CAT:S", "TABLE_SCHEM:S", "TABLE_NAME:S", "NON_UNIQUE:B",
      "INDEX_QUALIFIER:S", "INDEX_NAME:S", "TYPE:H", "ORDINAL_POSITION:H", "COLUMN_NAME:S", "ASC_OR_DESC:S",
      "CARDINALITY:I", "PAGES:I", "FILTER_CONDITION:S");
  static final String[][] BEST_ROW = cols("SCOPE:H", "COLUMN_NAME:S", "DATA_TYPE:I", "TYPE_NAME:S", "COLUMN_SIZE:I",
      "BUFFER_LENGTH:I", "DECIMAL_DIGITS:H", "PSEUDO_COLUMN:H");
  static final String[][] VERSION_COLUMNS = cols("SCOPE:H", "COLUMN_NAME:S", "DATA_TYPE:I", "TYPE_NAME:S",
      "COLUMN_SIZE:I", "BUFFER_LENGTH:I", "DECIMAL_DIGITS:H", "PSEUDO_COLUMN:H");
  static final String[][] TABLE_PRIVILEGES = cols("TABLE_CAT:S", "TABLE_SCHEM:S", "TABLE_NAME:S", "GRANTOR:S",
      "GRANTEE:S", "PRIVILEGE:S", "IS_GRANTABLE:S");
  static final String[][] COLUMN_PRIVILEGES = cols("TABLE_CAT:S", "TABLE_SCHEM:S", "TABLE_NAME:S", "COLUMN_NAME:S",
      "GRANTOR:S", "GRANTEE:S", "PRIVILEGE:S", "IS_GRANTABLE:S");
  static final String[][] PROCEDURES = cols("PROCEDURE_CAT:S", "PROCEDURE_SCHEM:S", "PROCEDURE_NAME:S",
      "RESERVED1:S", "RESERVED2:S", "RESERVED3:S", "REMARKS:S", "PROCEDURE_TYPE:H", "SPECIFIC_NAME:S");
  static final String[][] PROCEDURE_COLUMNS = cols("PROCEDURE_CAT:S", "PROCEDURE_SCHEM:S", "PROCEDURE_NAME:S",
      "COLUMN_NAME:S", "COLUMN_TYPE:H", "DATA_TYPE:I", "TYPE_NAME:S", "PRECISION:I", "LENGTH:I", "SCALE:H",
      "RADIX:H", "NULLABLE:H", "REMARKS:S", "COLUMN_DEF:S", "SQL_DATA_TYPE:I", "SQL_DATETIME_SUB:I",
      "CHAR_OCTET_LENGTH:I", "ORDINAL_POSITION:I", "IS_NULLABLE:S", "SPECIFIC_NAME:S");
  static final String[][] FUNCTIONS = cols("FUNCTION_CAT:S", "FUNCTION_SCHEM:S", "FUNCTION_NAME:S", "REMARKS:S",
      "FUNCTION_TYPE:H", "SPECIFIC_NAME:S");
  static final String[][] FUNCTION_COLUMNS = cols("FUNCTION_CAT:S", "FUNCTION_SCHEM:S", "FUNCTION_NAME:S",
      "COLUMN_NAME:S", "COLUMN_TYPE:H", "DATA_TYPE:I", "TYPE_NAME:S", "PRECISION:I", "LENGTH:I", "SCALE:H",
      "RADIX:H", "NULLABLE:H", "REMARKS:S", "CHAR_OCTET_LENGTH:I", "ORDINAL_POSITION:I", "IS_NULLABLE:S",
      "SPECIFIC_NAME:S");
  static final String[][] UDTS = cols("TYPE_CAT:S", "TYPE_SCHEM:S", "TYPE_NAME:S", "CLASS_NAME:S", "DATA_TYPE:I",
      "REMARKS:S", "BASE_TYPE:H");
  static final String[][] SUPER_TYPES = cols("TYPE_CAT:S", "TYPE_SCHEM:S", "TYPE_NAME:S", "SUPERTYPE_CAT:S",
      "SUPERTYPE_SCHEM:S", "SUPERTYPE_NAME:S");
  static final String[][] SUPER_TABLES = cols("TABLE_CAT:S", "TABLE_SCHEM:S", "TABLE_NAME:S", "SUPERTABLE_NAME:S");
  static final String[][] ATTRIBUTES = cols("TYPE_CAT:S", "TYPE_SCHEM:S", "TYPE_NAME:S", "ATTR_NAME:S",
      "DATA_TYPE:I", "ATTR_TYPE_NAME:S", "ATTR_SIZE:I", "DECIMAL_DIGITS:I", "NUM_PREC_RADIX:I", "NULLABLE:I",
      "REMARKS:S", "ATTR_DEF:S", "SQL_DATA_TYPE:I", "SQL_DATETIME_SUB:I", "CHAR_OCTET_LENGTH:I",
      "ORDINAL_POSITION:I", "IS_NULLABLE:S", "SCOPE_CATALOG:S", "SCOPE_SCHEMA:S", "SCOPE_TABLE:S",
      "SOURCE_DATA_TYPE:H");
  static final String[][] PSEUDO_COLUMNS = cols("TABLE_CAT:S", "TABLE_SCHEM:S", "TABLE_NAME:S", "COLUMN_NAME:S",
      "DATA_TYPE:I", "COLUMN_SIZE:I", "DECIMAL_DIGITS:I", "NUM_PREC_RADIX:I", "COLUMN_USAGE:S", "REMARKS:S",
      "CHAR_OCTET_LENGTH:I", "IS_NULLABLE:S");
  static final String[][] CLIENT_INFO = cols("NAME:S", "MAX_LEN:I", "DEFAULT_VALUE:S", "DESCRIPTION:S");

  private ResultSet empty(String[][] columns) throws SQLException {
    return result(columns, List.of());
  }

  /** An in-memory result with JDBC's column names and types, read with the Arrow JDBC driver's result set. */
  ResultSet result(String[][] columns, List<Object[]> rows) throws SQLException {
    List<Field> fields = new ArrayList<>();
    for (String[] c : columns) {
      ArrowType t = switch (c[1]) {
        case "I" -> new ArrowType.Int(32, true);
        case "H" -> new ArrowType.Int(16, true);
        case "B" -> ArrowType.Bool.INSTANCE;
        default -> ArrowType.Utf8.INSTANCE;
      };
      fields.add(new Field(c[0], FieldType.nullable(t), null));
    }
    VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(fields), allocator);
    try {
      root.allocateNew();
      for (int r = 0; r < rows.size(); r++) {
        Object[] row = rows.get(r);
        for (int i = 0; i < columns.length; i++) {
          Object v = row[i];
          FieldVector vec = root.getVector(i);
          if (v == null) {
            vec.setNull(r);
          } else if (vec instanceof VarCharVector x) {
            x.setSafe(r, String.valueOf(v).getBytes(StandardCharsets.UTF_8));
          } else if (vec instanceof IntVector x) {
            x.setSafe(r, ((Number) v).intValue());
          } else if (vec instanceof SmallIntVector x) {
            x.setSafe(r, ((Number) v).shortValue());
          } else if (vec instanceof BitVector x) {
            x.setSafe(r, Boolean.TRUE.equals(v) ? 1 : 0);
          }
        }
      }
      root.setRowCount(rows.size());
      return ArrowFlightJdbcVectorSchemaRootResultSet.fromVectorSchemaRoot(root);
    } catch (SQLException | RuntimeException e) {
      root.close();
      throw e;
    }
  }
}
