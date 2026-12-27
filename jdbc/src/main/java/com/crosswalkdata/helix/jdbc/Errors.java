package com.crosswalkdata.helix.jdbc;

import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLInvalidAuthorizationSpecException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import org.apache.arrow.flight.ErrorFlightMetadata;
import org.apache.arrow.flight.FlightRuntimeException;

/**
 * Flight errors as JDBC exceptions. The server's message starts with its stable Helix code (for example
 * {@code HDS-SQL-PARSE: ...}), which stays first in the exception's message; the SQL state follows the code.
 */
final class Errors {
  /** The status metadata key the server puts its code in. */
  static final String CODE = "helix-error-code";

  private Errors() {}

  static SQLException of(Throwable t) {
    if (t instanceof SQLException s) return s;
    if (t instanceof FlightRuntimeException f) return of(f);
    return new SQLException(t.getMessage() == null ? t.toString() : t.getMessage(), "HY000", t);
  }

  static SQLException of(FlightRuntimeException e) {
    String code = codeOf(e);
    String message = e.status().description();
    if (message == null || message.isBlank()) message = e.status().code() + (code == null ? "" : ": " + code);
    if (code != null) {
      if (code.equals("HDS-TIMEOUT")) return new SQLTimeoutException(message, "HYT00", e);
      if (code.equals("HDS-CANCELLED")) return new SQLException(message, "HY008", e);
      if (code.startsWith("HDS-SQL")) return new SQLSyntaxErrorException(message, "42000", e);
      if (code.equals("HDS-PERMISSION")) return new SQLSyntaxErrorException(message, "42501", e);
      if (code.startsWith("HDS-SIGNIN") || code.equals("HDS-SESSION-ENDED")) {
        return new SQLInvalidAuthorizationSpecException(message, "28000", e);
      }
      if (code.equals("HDS-OPTION")) return new SQLNonTransientConnectionException(message, "08001", e);
      if (code.equals("HDS-BUSY")) return new SQLTransientConnectionException(message, "08004", e);
    }
    return switch (e.status().code()) {
      case TIMED_OUT -> new SQLTimeoutException(message, "HYT00", e);
      case CANCELLED -> new SQLException(message, "HY008", e);
      case UNAUTHENTICATED -> new SQLInvalidAuthorizationSpecException(message, "28000", e);
      case UNAUTHORIZED -> new SQLSyntaxErrorException(message, "42501", e);
      case INVALID_ARGUMENT -> new SQLSyntaxErrorException(message, "42000", e);
      case UNAVAILABLE -> new SQLNonTransientConnectionException(message, "08006", e);
      case UNIMPLEMENTED -> new SQLFeatureNotSupportedException(message, "0A000", e);
      default -> new SQLException(message, "HY000", e);
    };
  }

  static String codeOf(FlightRuntimeException e) {
    ErrorFlightMetadata md = e.status().metadata();
    if (md != null && md.containsKey(CODE)) return md.get(CODE);
    String d = e.status().description();
    if (d != null && d.startsWith("HDS-")) {
      int colon = d.indexOf(':');
      return colon > 0 ? d.substring(0, colon) : null;
    }
    return null;
  }

  static SQLException closed(String what) {
    return new SQLNonTransientConnectionException("the " + what + " is closed", "08003");
  }

  static SQLFeatureNotSupportedException unsupported(String what) {
    return new SQLFeatureNotSupportedException(what + " is not supported: Helix Data Services is read-only, with "
        + "forward-only results", "0A000");
  }

  static SQLException readOnly() {
    return new SQLException("Helix Data Services is read-only: only queries can run", "25006");
  }
}
