package com.crosswalkdata.helix.jdbc;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.driver.jdbc.ArrowFlightJdbcVectorSchemaRootResultSet;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.util.TransferPair;

/**
 * A forward-only, read-only result over a Flight stream, one Arrow batch at a time. The values, their conversions
 * and the column metadata are the Apache Arrow Flight SQL JDBC driver's ({@link ArrowFlightJdbcVectorSchemaRootResultSet}
 * over each batch); this class moves from batch to batch, applies the row limit, and ties the result to its
 * statement. Each batch's buffers move (no copy) from the stream into the batch's own root, freed when the next
 * batch comes or the result closes.
 */
final class HelixResultSet implements InvocationHandler {

  private final HelixStatement statement;
  private final FlightStream stream;
  private final long maxRows;
  private final Runnable onClose;
  private final BufferAllocator allocator;
  private ResultSet batch;
  private ResultSetMetaData metaData;
  private long row;
  private boolean done;
  private boolean streamEnded;
  private boolean closed;
  private ResultSet proxy;
  /** Warnings on this result (CWDI-517: a result cut at a row limit); the statement gets them too. */
  private java.sql.SQLWarning warnings;

  private HelixResultSet(HelixStatement statement, FlightStream stream, long maxRows, Runnable onClose) {
    this.statement = statement;
    this.stream = stream;
    this.maxRows = maxRows;
    this.onClose = onClose;
    this.allocator = statement.connection.allocator;
  }

  static ResultSet open(HelixStatement statement, FlightStream stream, long maxRows, Runnable onClose)
      throws SQLException {
    HelixResultSet h = new HelixResultSet(statement, stream, maxRows, onClose);
    try {
      h.batch = h.emptyBatch(); // the columns are known before the first row
      h.metaData = h.batch.getMetaData();
    } catch (FlightRuntimeException e) {
      h.closeQuietly();
      throw statement.isCancelled() ? HelixStatement.cancelledException() : Errors.of(e);
    }
    h.proxy = (ResultSet) Proxy.newProxyInstance(HelixResultSet.class.getClassLoader(),
        new Class<?>[] {ResultSet.class}, h);
    return h.proxy;
  }

  private ResultSet emptyBatch() throws SQLException {
    VectorSchemaRoot root = VectorSchemaRoot.create(stream.getSchema(), allocator);
    return ArrowFlightJdbcVectorSchemaRootResultSet.fromVectorSchemaRoot(root);
  }

  /** The next row: within the batch, else from the next batch; false at the end or at the row limit. */
  private boolean next() throws SQLException {
    if (done) return false;
    if (maxRows > 0 && row >= maxRows) {
      finish();
      return false;
    }
    while (!batch.next()) {
      boolean more;
      try {
        more = stream.next();
      } catch (FlightRuntimeException e) {
        done = true;
        streamEnded = true;
        throw statement.isCancelled() ? HelixStatement.cancelledException() : Errors.of(e);
      }
      if (!more) {
        streamEnded = true;
        finish();
        return false;
      }
      warnFrom(stream.getLatestMetadata());
      ResultSet previous = batch;
      batch = ArrowFlightJdbcVectorSchemaRootResultSet.fromVectorSchemaRoot(take(stream.getRoot()));
      previous.close();
    }
    row++;
    return true;
  }

  /** Moves the stream's current batch into a root of its own; the stream's root is refilled by the next batch. */
  private VectorSchemaRoot take(VectorSchemaRoot from) {
    List<FieldVector> vectors = new ArrayList<>(from.getFieldVectors().size());
    for (FieldVector v : from.getFieldVectors()) {
      TransferPair t = v.getTransferPair(allocator);
      t.transfer();
      vectors.add((FieldVector) t.getTo());
    }
    VectorSchemaRoot root = new VectorSchemaRoot(from.getSchema().getFields(), vectors, from.getRowCount());
    from.setRowCount(0);
    return root;
  }

  /** The last batch carries the server's end record; a warning in it goes on this result and its statement. */
  private void warnFrom(org.apache.arrow.memory.ArrowBuf metadata) {
    if (metadata == null) return;
    byte[] b = new byte[(int) Math.min(metadata.readableBytes(), 64 * 1024)];
    metadata.getBytes(metadata.readerIndex(), b);
    java.sql.SQLWarning w = EndRecord.warning(b);
    if (w == null) return;
    if (warnings == null) warnings = w;
    else warnings.setNextWarning(w);
    statement.warn(EndRecord.warning(b));
  }

  private void finish() {
    done = true;
  }

  private void close() {
    if (closed) return;
    closed = true;
    closeQuietly();
    statement.resultClosed(proxy);
  }

  private void closeQuietly() {
    try {
      if (batch != null) batch.close();
    } catch (Exception ignored) {
      // closing
    }
    try {
      // Before the end, closing the stream cancels the call: the server stops the query.
      if (!streamEnded) stream.cancel("the result was closed before its end", null);
    } catch (RuntimeException ignored) {
      // over already
    }
    try {
      stream.close();
    } catch (Exception ignored) {
      // a cancelled stream may complain on close
    }
    onClose.run();
  }

  @Override
  public Object invoke(Object p, Method m, Object[] args) throws Throwable {
    String name = m.getName();
    switch (name) {
      case "close":
        close();
        return null;
      case "isClosed":
        return closed;
      case "unwrap": {
        Class<?> c = (Class<?>) args[0];
        if (c.isInstance(p)) return p;
        throw new SQLException("not a wrapper for " + c.getName(), "HY000");
      }
      case "isWrapperFor":
        return ((Class<?>) args[0]).isInstance(p);
      case "hashCode":
        return System.identityHashCode(p);
      case "equals":
        return p == args[0];
      case "toString":
        return "HelixResultSet@" + Integer.toHexString(System.identityHashCode(p));
      default:
        break;
    }
    if (closed) throw Errors.closed("result set");
    switch (name) {
      case "next":
        return next();
      case "getWarnings":
        return warnings;
      case "clearWarnings":
        warnings = null;
        return null;
      case "getStatement":
        return statement;
      case "getMetaData":
        return metaData;
      case "getRow":
        return done ? 0 : (int) Math.min(Integer.MAX_VALUE, row);
      case "isBeforeFirst":
        return row == 0 && !done;
      case "isAfterLast":
        return done && row > 0;
      case "isFirst":
        return row == 1 && !done;
      case "getType":
        return ResultSet.TYPE_FORWARD_ONLY;
      case "getConcurrency":
        return ResultSet.CONCUR_READ_ONLY;
      case "getHoldability":
        return ResultSet.CLOSE_CURSORS_AT_COMMIT;
      case "getFetchDirection":
        return ResultSet.FETCH_FORWARD;
      case "setFetchDirection":
        if ((Integer) args[0] != ResultSet.FETCH_FORWARD) throw Errors.unsupported("fetching backwards");
        return null;
      case "getFetchSize":
        return statement.getFetchSize();
      case "setFetchSize":
        if ((Integer) args[0] < 0) throw new SQLException("the fetch size can't be negative", "HY092");
        return null; // a hint only
      case "isLast", "beforeFirst", "afterLast", "first", "last", "absolute", "relative", "previous":
        throw Errors.unsupported("moving in a forward-only result (" + name + ")");
      case "getCursorName":
        throw Errors.unsupported("named cursors");
      default:
        break;
    }
    if (name.startsWith("update") || name.equals("insertRow") || name.equals("deleteRow")
        || name.equals("refreshRow") || name.equals("moveToInsertRow") || name.equals("moveToCurrentRow")
        || name.equals("cancelRowUpdates") || name.startsWith("row")) {
      throw Errors.unsupported("changing a result (" + name + ")");
    }
    boolean value = name.startsWith("get") && !name.equals("getWarnings");
    if (value && !done && row == 0) {
      throw new SQLException("there is no current row: call next() first", "24000");
    }
    if (value && done) {
      throw new SQLException("there is no current row: the result has ended", "24000");
    }
    try {
      return m.invoke(batch, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }
}
