package com.crosswalkdata.helix.dataservices.flight;

import com.crosswalkdata.helix.dataservices.engine.EngineException;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.ErrorFlightMetadata;
import org.apache.arrow.flight.FlightRuntimeException;

/**
 * Errors on the wire: a Flight status code, a message that starts with the stable Helix error code (what JDBC and ADBC
 * clients show), and the code, line and column again as status metadata for clients that read them.
 */
public final class FlightErrors {
  /** Status metadata keys. */
  public static final String CODE = "helix-error-code";
  public static final String LINE = "helix-error-line";
  public static final String COLUMN = "helix-error-column";

  private FlightErrors() {}

  public static FlightRuntimeException error(CallStatus status, String code, String message) {
    ErrorFlightMetadata md = new ErrorFlightMetadata();
    md.insert(CODE, code);
    return status.withDescription(code + ": " + message).withMetadata(md).toRuntimeException();
  }

  /** An engine error with the Flight status that fits its code. */
  public static FlightRuntimeException from(EngineException e) {
    ErrorFlightMetadata md = new ErrorFlightMetadata();
    md.insert(CODE, e.code());
    String text = e.getMessage();
    if (e.line() > 0) {
      md.insert(LINE, Integer.toString(e.line()));
      md.insert(COLUMN, Integer.toString(e.column()));
      if (!text.contains("line " + e.line())) text += " (line " + e.line() + ", column " + e.column() + ")";
    }
    return statusFor(e.code()).withDescription(text).withMetadata(md).toRuntimeException();
  }

  static CallStatus statusFor(String code) {
    if (code.startsWith("HDS-SQL") || code.equals("HDS-STALE") || code.equals("HDS-OPTION")) {
      return CallStatus.INVALID_ARGUMENT;
    }
    return switch (code) {
      case "HDS-CANCELLED" -> CallStatus.CANCELLED;
      case "HDS-TIMEOUT" -> CallStatus.TIMED_OUT;
      case "HDS-BUSY", "HDS-RESOURCES", "HDS-ROW-LIMIT" -> CallStatus.RESOURCE_EXHAUSTED;
      case "HDS-PERMISSION" -> CallStatus.UNAUTHORIZED;
      case "HDS-NOT-FOUND", "HDS-STATEMENT" -> CallStatus.NOT_FOUND;
      default -> CallStatus.INTERNAL;
    };
  }

  /** The Helix code of a Flight error, from its metadata or its message; null when it has none. */
  public static String codeOf(FlightRuntimeException e) {
    ErrorFlightMetadata md = e.status().metadata();
    if (md != null && md.containsKey(CODE)) return md.get(CODE);
    String d = e.status().description();
    return d != null && d.startsWith("HDS-") ? d.substring(0, Math.max(d.indexOf(':'), 0)) : null;
  }
}
