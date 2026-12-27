package com.crosswalkdata.helix.jdbc;

import java.io.InputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Date;
import java.sql.NClob;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLType;
import java.sql.SQLXML;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.Calendar;
import org.apache.arrow.driver.jdbc.ArrowFlightJdbcVectorSchemaRootResultSet;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.vector.VectorSchemaRoot;

/**
 * A real prepared statement: the server plans it once, and its result columns ({@link #getMetaData}) and parameter
 * types ({@link #getParameterMetaData}) are known before it runs. Values are sent typed, as Arrow, in the types the
 * server declared; the SQL text is never edited.
 */
final class HelixPreparedStatement extends HelixStatement implements PreparedStatement {

  private final FlightSqlClient.PreparedStatement prepared;
  private final Parameters parameters;
  private ResultSetMetaData resultMetaData;

  HelixPreparedStatement(HelixConnection connection, String query) throws SQLException {
    super(connection);
    try {
      prepared = connection.sql.prepare(query, connection.metadataOptions());
    } catch (FlightRuntimeException e) {
      throw Errors.of(e);
    }
    parameters = new Parameters(prepared.getParameterSchema());
  }

  @Override
  public ResultSet executeQuery() throws SQLException {
    startRun();
    Run run = newRun();
    VectorSchemaRoot values = parameters.root(connection.allocator);
    FlightInfo info;
    try {
      if (values != null) prepared.setParameters(values); // sent with the next execute; freed by clearParameters
      info = prepared.execute(options(run));
    } catch (FlightRuntimeException e) {
      throw isCancelled() ? cancelledException() : Errors.of(e);
    } finally {
      if (values != null) prepared.clearParameters();
    }
    return open(info, run);
  }

  @Override
  public boolean execute() throws SQLException {
    executeQuery();
    return true;
  }

  @Override
  public int executeUpdate() throws SQLException {
    checkOpen();
    throw Errors.readOnly();
  }

  @Override
  public long executeLargeUpdate() throws SQLException {
    return executeUpdate();
  }

  /** The SQL of a prepared statement is fixed: JDBC forbids passing SQL again. */
  private static SQLException noSql() {
    return new SQLException("a prepared statement runs its own SQL: call executeQuery() without SQL", "HY000");
  }

  @Override
  public ResultSet executeQuery(String sql) throws SQLException {
    throw noSql();
  }

  @Override
  public boolean execute(String sql) throws SQLException {
    throw noSql();
  }

  @Override
  public int executeUpdate(String sql) throws SQLException {
    throw noSql();
  }

  @Override
  public void addBatch() throws SQLException {
    throw Errors.unsupported("batches");
  }

  @Override
  public ResultSetMetaData getMetaData() throws SQLException {
    checkOpen();
    if (resultMetaData == null) {
      VectorSchemaRoot empty = VectorSchemaRoot.create(prepared.getResultSetSchema(), connection.allocator);
      try (ResultSet rs = ArrowFlightJdbcVectorSchemaRootResultSet.fromVectorSchemaRoot(empty)) {
        resultMetaData = rs.getMetaData();
      }
    }
    return resultMetaData;
  }

  @Override
  public ParameterMetaData getParameterMetaData() throws SQLException {
    checkOpen();
    return parameters.metaData();
  }

  @Override
  public void close() throws SQLException {
    if (isClosed()) return;
    try {
      super.close();
    } finally {
      try {
        prepared.close(connection.metadataOptions());
      } catch (RuntimeException ignored) {
        // the server frees idle prepared statements on its own
      }
    }
  }

  // ------------------------------------------------------------------ values

  private void set(int index, Object value) throws SQLException {
    checkOpen();
    parameters.set(index, value);
  }

  @Override
  public void clearParameters() throws SQLException {
    checkOpen();
    parameters.clear();
  }

  @Override
  public void setNull(int index, int sqlType) throws SQLException {
    set(index, null);
  }

  @Override
  public void setNull(int index, int sqlType, String typeName) throws SQLException {
    set(index, null);
  }

  @Override
  public void setBoolean(int index, boolean x) throws SQLException {
    set(index, x);
  }

  @Override
  public void setByte(int index, byte x) throws SQLException {
    set(index, (long) x);
  }

  @Override
  public void setShort(int index, short x) throws SQLException {
    set(index, (long) x);
  }

  @Override
  public void setInt(int index, int x) throws SQLException {
    set(index, (long) x);
  }

  @Override
  public void setLong(int index, long x) throws SQLException {
    set(index, x);
  }

  @Override
  public void setFloat(int index, float x) throws SQLException {
    set(index, (double) x);
  }

  @Override
  public void setDouble(int index, double x) throws SQLException {
    set(index, x);
  }

  @Override
  public void setBigDecimal(int index, BigDecimal x) throws SQLException {
    set(index, x);
  }

  @Override
  public void setString(int index, String x) throws SQLException {
    set(index, x);
  }

  @Override
  public void setNString(int index, String x) throws SQLException {
    set(index, x);
  }

  @Override
  public void setDate(int index, Date x) throws SQLException {
    set(index, x == null ? null : x.toLocalDate());
  }

  @Override
  public void setDate(int index, Date x, Calendar cal) throws SQLException {
    set(index, x == null ? null : Parameters.inZone(x, cal));
  }

  @Override
  public void setTime(int index, Time x) throws SQLException {
    set(index, x == null ? null : x.toLocalTime());
  }

  @Override
  public void setTime(int index, Time x, Calendar cal) throws SQLException {
    set(index, x == null ? null : Parameters.inZone(x, cal));
  }

  @Override
  public void setTimestamp(int index, Timestamp x) throws SQLException {
    set(index, x == null ? null : x.toLocalDateTime());
  }

  @Override
  public void setTimestamp(int index, Timestamp x, Calendar cal) throws SQLException {
    set(index, x == null ? null : Parameters.inZone(x, cal));
  }

  @Override
  public void setObject(int index, Object x) throws SQLException {
    set(index, Parameters.normalize(x));
  }

  @Override
  public void setObject(int index, Object x, int targetSqlType) throws SQLException {
    set(index, Parameters.normalize(x));
  }

  @Override
  public void setObject(int index, Object x, int targetSqlType, int scaleOrLength) throws SQLException {
    set(index, Parameters.normalize(x));
  }

  @Override
  public void setObject(int index, Object x, SQLType targetSqlType) throws SQLException {
    set(index, Parameters.normalize(x));
  }

  @Override
  public void setObject(int index, Object x, SQLType targetSqlType, int scaleOrLength) throws SQLException {
    set(index, Parameters.normalize(x));
  }

  @Override
  public void setBytes(int index, byte[] x) throws SQLException {
    set(index, x == null ? null : Arrays.copyOf(x, x.length));
  }

  @Override
  public void setURL(int index, URL x) throws SQLException {
    set(index, x == null ? null : x.toString());
  }

  // ------------------------------------------------------------------ not supported

  @Override
  public void setAsciiStream(int index, InputStream x, int length) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setAsciiStream(int index, InputStream x, long length) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setAsciiStream(int index, InputStream x) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  @Deprecated
  public void setUnicodeStream(int index, InputStream x, int length) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setBinaryStream(int index, InputStream x, int length) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setBinaryStream(int index, InputStream x, long length) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setBinaryStream(int index, InputStream x) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setCharacterStream(int index, Reader reader, int length) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setCharacterStream(int index, Reader reader, long length) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setCharacterStream(int index, Reader reader) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setNCharacterStream(int index, Reader value, long length) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setNCharacterStream(int index, Reader value) throws SQLException {
    throw Errors.unsupported("stream values");
  }

  @Override
  public void setRef(int index, Ref x) throws SQLException {
    throw Errors.unsupported("REF values");
  }

  @Override
  public void setBlob(int index, Blob x) throws SQLException {
    throw Errors.unsupported("BLOB values");
  }

  @Override
  public void setBlob(int index, InputStream inputStream, long length) throws SQLException {
    throw Errors.unsupported("BLOB values");
  }

  @Override
  public void setBlob(int index, InputStream inputStream) throws SQLException {
    throw Errors.unsupported("BLOB values");
  }

  @Override
  public void setClob(int index, Clob x) throws SQLException {
    throw Errors.unsupported("CLOB values");
  }

  @Override
  public void setClob(int index, Reader reader, long length) throws SQLException {
    throw Errors.unsupported("CLOB values");
  }

  @Override
  public void setClob(int index, Reader reader) throws SQLException {
    throw Errors.unsupported("CLOB values");
  }

  @Override
  public void setNClob(int index, NClob value) throws SQLException {
    throw Errors.unsupported("NCLOB values");
  }

  @Override
  public void setNClob(int index, Reader reader, long length) throws SQLException {
    throw Errors.unsupported("NCLOB values");
  }

  @Override
  public void setNClob(int index, Reader reader) throws SQLException {
    throw Errors.unsupported("NCLOB values");
  }

  @Override
  public void setArray(int index, Array x) throws SQLException {
    throw Errors.unsupported("array values");
  }

  @Override
  public void setRowId(int index, RowId x) throws SQLException {
    throw Errors.unsupported("row ids");
  }

  @Override
  public void setSQLXML(int index, SQLXML xmlObject) throws SQLException {
    throw Errors.unsupported("XML values");
  }
}
