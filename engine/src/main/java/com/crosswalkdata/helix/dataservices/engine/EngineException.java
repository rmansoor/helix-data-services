package com.crosswalkdata.helix.dataservices.engine;

/**
 * A query error with a stable code and, for SQL errors, a position. Codes: HDS-SQL-PARSE, HDS-SQL-VALIDATE,
 * HDS-SQL-FUNCTION, HDS-SQL-PARAMETERS, HDS-EXECUTE, HDS-SCAN-FAILED, HDS-SCAN-SCHEMA, HDS-CANCELLED, HDS-TIMEOUT,
 * HDS-BUSY, HDS-RESOURCES.
 */
public class EngineException extends RuntimeException {
  private final String code;
  private final int line;
  private final int column;
  private final String token;

  public EngineException(String code, String message) {
    this(code, message, 0, 0, null, null);
  }

  public EngineException(String code, String message, Throwable cause) {
    this(code, message, 0, 0, null, cause);
  }

  public EngineException(String code, String message, int line, int column, String token, Throwable cause) {
    super(code + ": " + message, cause);
    this.code = code;
    this.line = line;
    this.column = column;
    this.token = token;
  }

  public String code() {
    return code;
  }

  /** 1-based line of the error in the SQL text, or 0. */
  public int line() {
    return line;
  }

  /** 1-based column, or 0. */
  public int column() {
    return column;
  }

  /** The SQL text at the error, or null. */
  public String token() {
    return token;
  }
}
