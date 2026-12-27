package com.crosswalkdata.helix.dataservices.connector;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLInvalidAuthorizationSpecException;
import java.sql.SQLTimeoutException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import org.pentaho.helix.connector.spi.Column;
import org.pentaho.helix.connector.spi.ConnectorContext;
import org.pentaho.helix.connector.spi.ConnectorException;
import org.pentaho.helix.connector.spi.ConnectorSession;
import org.pentaho.helix.connector.spi.Filter;
import org.pentaho.helix.connector.spi.Namespace;
import org.pentaho.helix.connector.spi.PortableType;
import org.pentaho.helix.connector.spi.ReadRequest;
import org.pentaho.helix.connector.spi.RowStream;
import org.pentaho.helix.connector.spi.Rows;
import org.pentaho.helix.connector.spi.TableRef;
import org.pentaho.helix.connector.spi.TableSchema;

/**
 * One connection to Helix Data Services. Namespaces are projects, tables are the services the account may see, and a
 * read is one SQL query: the requested columns, every filter as a bound parameter, and the limit, all of which the
 * server pushes into the service's pipeline where it can (design section 5.4). The server applies the whole query, so
 * the rows are exact; {@link Rows#apply} is not needed on top.
 */
final class HelixServicesSession implements ConnectorSession {

  static final String CATALOG = "helix";

  private final Connection connection;
  private final String project;
  private final ConnectorContext context;

  HelixServicesSession(Connection connection, String project, ConnectorContext context) {
    this.connection = connection;
    this.project = project;
    this.context = context;
  }

  @Override
  public void test() {
    try (ResultSet rs = connection.getMetaData().getSchemas()) {
      rs.next();
    } catch (SQLException e) {
      throw translate(e, "test the connection");
    }
  }

  @Override
  public List<Namespace> namespaces() {
    List<Namespace> out = new ArrayList<>();
    try (ResultSet rs = connection.getMetaData().getSchemas()) {
      while (rs.next()) {
        String schema = rs.getString("TABLE_SCHEM");
        if (project == null || project.equalsIgnoreCase(schema)) out.add(Namespace.of(schema));
      }
    } catch (SQLException e) {
      throw translate(e, "list the projects");
    }
    return out;
  }

  @Override
  public List<TableRef> tables(Namespace namespace) {
    String schema = schemaOf(namespace);
    List<TableRef> out = new ArrayList<>();
    try (ResultSet rs = connection.getMetaData().getTables(CATALOG, schema, "%", null)) {
      while (rs.next()) out.add(new TableRef(Namespace.of(rs.getString("TABLE_SCHEM")), rs.getString("TABLE_NAME")));
    } catch (SQLException e) {
      throw translate(e, "list the services of " + schema);
    }
    return out;
  }

  @Override
  public TableSchema describe(TableRef table) {
    String schema = schemaOf(table.namespace());
    List<Column> columns = new ArrayList<>();
    try (ResultSet rs = connection.getMetaData().getColumns(CATALOG, schema, table.name(), "%")) {
      while (rs.next()) {
        int jdbc = rs.getInt("DATA_TYPE");
        int precision = Math.max(0, rs.getInt("COLUMN_SIZE"));
        int scale = Math.max(0, rs.getInt("DECIMAL_DIGITS"));
        PortableType type = portable(jdbc);
        if (type != PortableType.DECIMAL) {
          precision = 0;
          scale = 0;
        } else if (scale > precision) {
          scale = precision;
        }
        columns.add(new Column(rs.getString("COLUMN_NAME"), type, precision, scale,
            rs.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls));
      }
    } catch (SQLException e) {
      throw translate(e, "describe " + table);
    }
    if (columns.isEmpty()) {
      throw new ConnectorException(ConnectorException.Reason.NOT_FOUND, "There is no service " + table
          + " this account may read");
    }
    return new TableSchema(new TableRef(Namespace.of(schema), table.name()), columns);
  }

  @Override
  public RowStream read(TableRef table, ReadRequest request) {
    TableSchema full = describe(table);
    TableSchema out = full.project(request.columns());
    for (Filter f : request.filters()) {
      Column c = full.column(f.column()).orElseThrow(() -> new ConnectorException(ConnectorException.Reason.CONFIG,
          "The service " + table + " has no column " + f.column()));
      for (Object v : f.values()) {
        if (!c.type().accepts(v)) {
          throw new ConnectorException(ConnectorException.Reason.CONFIG, "The filter on " + c.name() + " needs "
              + c.type().json() + " values");
        }
      }
    }
    Sql sql = sql(full, out, request);
    long max = context.maxRows();
    long cap = request.limit() == 0 ? max : max == 0 ? request.limit() : Math.min(request.limit(), max);
    PreparedStatement st = null;
    try {
      st = connection.prepareStatement(sql.text());
      for (int i = 0; i < sql.values().size(); i++) bind(st, i + 1, sql.values().get(i));
      if (cap > 0) st.setLargeMaxRows(cap);
      if (context.timeout() != null && !context.timeout().isZero()) {
        st.setQueryTimeout((int) Math.max(1, Math.min(Integer.MAX_VALUE, context.timeout().toSeconds())));
      }
      ResultSet rs = st.executeQuery();
      PreparedStatement statement = st;
      return Rows.of(out, new ResultRows(rs, out), () -> {
        try {
          statement.cancel();
        } catch (SQLException ignored) {
          // already done
        }
        try {
          statement.close();
        } catch (SQLException ignored) {
          // closing
        }
      });
    } catch (SQLException e) {
      if (st != null) {
        try {
          st.close();
        } catch (SQLException ignored) {
          // closing after a failure
        }
      }
      throw translate(e, "read " + table);
    }
  }

  @Override
  public void close() {
    try {
      connection.close(); // also signs the session out on the server
    } catch (SQLException ignored) {
      // the session expires on its own
    }
  }

  // ------------------------------------------------------------------ SQL

  record Sql(String text, List<Object> values) {}

  /** {@code SELECT "a","b" FROM "project"."service" WHERE ... LIMIT n}; every value is a parameter. */
  static Sql sql(TableSchema full, TableSchema out, ReadRequest request) {
    StringBuilder s = new StringBuilder("SELECT ");
    List<Column> cols = out.columns();
    for (int i = 0; i < cols.size(); i++) s.append(i == 0 ? "" : ", ").append(quote(cols.get(i).name()));
    TableRef t = full.table();
    s.append(" FROM ").append(quote(t.namespace().path().get(0))).append('.').append(quote(t.name()));
    List<Object> values = new ArrayList<>();
    String and = " WHERE ";
    for (Filter f : request.filters()) {
      String name = quote(full.column(f.column()).orElseThrow().name());
      s.append(and);
      and = " AND ";
      switch (f.op()) {
        case IS_NULL -> s.append(name).append(" IS NULL");
        case IS_NOT_NULL -> s.append(name).append(" IS NOT NULL");
        case IN -> {
          s.append(name).append(" IN (");
          for (int i = 0; i < f.values().size(); i++) s.append(i == 0 ? "?" : ", ?");
          s.append(')');
          values.addAll(f.values());
        }
        default -> {
          s.append(name).append(switch (f.op()) {
            case EQ -> " = ?";
            case NE -> " <> ?";
            case LT -> " < ?";
            case LE -> " <= ?";
            case GT -> " > ?";
            default -> " >= ?";
          });
          values.add(f.values().get(0));
        }
      }
    }
    if (request.limit() > 0) s.append(" LIMIT ").append(request.limit());
    return new Sql(s.toString(), List.copyOf(values));
  }

  static String quote(String identifier) {
    return '"' + identifier.replace("\"", "\"\"") + '"';
  }

  static void bind(PreparedStatement st, int i, Object v) throws SQLException {
    if (v instanceof String x) st.setString(i, x);
    else if (v instanceof Long x) st.setLong(i, x);
    else if (v instanceof BigDecimal x) st.setBigDecimal(i, x);
    else if (v instanceof Double x) st.setDouble(i, x);
    else if (v instanceof Boolean x) st.setBoolean(i, x);
    else if (v instanceof LocalDate x) st.setDate(i, java.sql.Date.valueOf(x));
    else if (v instanceof LocalDateTime x) st.setTimestamp(i, Timestamp.valueOf(x));
    else if (v instanceof OffsetDateTime x) st.setTimestamp(i, Timestamp.from(x.toInstant()));
    else if (v instanceof byte[] x) st.setBytes(i, x);
    else throw new ConnectorException(ConnectorException.Reason.CONFIG, "Unsupported filter value type "
          + v.getClass().getSimpleName());
  }

  static PortableType portable(int jdbc) {
    return switch (jdbc) {
      case Types.BIGINT, Types.INTEGER, Types.SMALLINT, Types.TINYINT -> PortableType.INTEGER;
      case Types.DECIMAL, Types.NUMERIC -> PortableType.DECIMAL;
      case Types.DOUBLE, Types.FLOAT, Types.REAL -> PortableType.DOUBLE;
      case Types.BOOLEAN, Types.BIT -> PortableType.BOOLEAN;
      case Types.DATE -> PortableType.DATE;
      case Types.TIMESTAMP -> PortableType.TIMESTAMP;
      case Types.TIMESTAMP_WITH_TIMEZONE -> PortableType.TIMESTAMP_TZ;
      case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB -> PortableType.BINARY;
      default -> PortableType.STRING;
    };
  }

  private String schemaOf(Namespace ns) {
    if (ns == null || ns.path().isEmpty()) {
      if (project != null) return project;
      throw new ConnectorException(ConnectorException.Reason.CONFIG, "Name the project (the namespace) of the service");
    }
    String schema = ns.path().get(ns.path().size() - 1);
    if (project != null && !project.equalsIgnoreCase(schema)) {
      throw new ConnectorException(ConnectorException.Reason.NOT_FOUND, "This connection reads only project "
          + project);
    }
    return schema;
  }

  /** A server error as a connector failure: the server's messages carry no secret, only the HDS code and text. */
  static ConnectorException translate(SQLException e, String doing) {
    String state = e.getSQLState() == null ? "" : e.getSQLState();
    ConnectorException.Reason reason;
    if (e instanceof SQLInvalidAuthorizationSpecException || state.startsWith("28")) reason = ConnectorException.Reason.AUTH;
    else if (e instanceof SQLTimeoutException || state.equals("HYT00")) reason = ConnectorException.Reason.TIMEOUT;
    else if (state.equals("HY008")) reason = ConnectorException.Reason.CANCELLED;
    else if (state.startsWith("08")) reason = ConnectorException.Reason.UNREACHABLE;
    else if (state.equals("42501")) reason = ConnectorException.Reason.AUTH;
    else if (state.startsWith("42")) reason = ConnectorException.Reason.CONFIG;
    else if (state.equals("0A000")) reason = ConnectorException.Reason.UNSUPPORTED;
    else reason = ConnectorException.Reason.OTHER;
    String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
    if (message.length() > 300) message = message.substring(0, 300) + "...";
    return new ConnectorException(reason, "Could not " + doing + ": " + message);
  }

  /** Reads a result set as rows of the portable types, one row per {@code next()}. */
  static final class ResultRows implements Iterator<Object[]> {
    private final ResultSet rs;
    private final List<Column> columns;
    private Boolean ready;

    ResultRows(ResultSet rs, TableSchema schema) {
      this.rs = rs;
      this.columns = schema.columns();
    }

    @Override
    public boolean hasNext() {
      if (ready == null) {
        try {
          ready = rs.next();
        } catch (SQLException e) {
          throw translate(e, "read the next row");
        }
      }
      return ready;
    }

    @Override
    public Object[] next() {
      if (!hasNext()) throw new NoSuchElementException();
      ready = null;
      Object[] row = new Object[columns.size()];
      try {
        for (int i = 0; i < row.length; i++) row[i] = value(rs, i + 1, columns.get(i).type());
      } catch (SQLException e) {
        throw translate(e, "read a row");
      }
      return row;
    }

    static Object value(ResultSet rs, int i, PortableType type) throws SQLException {
      Object v = switch (type) {
        case INTEGER -> rs.getLong(i);
        case DECIMAL -> rs.getBigDecimal(i);
        case DOUBLE -> rs.getDouble(i);
        case BOOLEAN -> rs.getBoolean(i);
        case DATE -> {
          java.sql.Date d = rs.getDate(i);
          yield d == null ? null : d.toLocalDate();
        }
        case TIMESTAMP -> {
          Timestamp t = rs.getTimestamp(i);
          yield t == null ? null : t.toLocalDateTime();
        }
        case TIMESTAMP_TZ -> {
          Timestamp t = rs.getTimestamp(i);
          yield t == null ? null : t.toInstant().atOffset(ZoneOffset.UTC);
        }
        case BINARY -> rs.getBytes(i);
        default -> rs.getString(i);
      };
      return rs.wasNull() ? null : v;
    }
  }
}
