package com.crosswalkdata.helix.dataservices.pushdown;

/**
 * What a pipeline step means for push-down. The worker plugin maps concrete step types to these kinds; anything it
 * does not know is {@link #OTHER}, a barrier. Only the listed transparent kinds pass columns through unchanged.
 */
public enum StepKind {
  /** A database query step: its SQL can be wrapped with columns, filters and a limit. */
  TABLE_INPUT(true, true, true),
  /** A Helix connector read: columns, filters and limit go into its read request. */
  CONNECTOR_INPUT(true, true, true),
  /**
   * A MongoDB input reading with a find query (CWDI-525): the worker adds wider conditions for the filters and a
   * projection for the columns; it never pushes the limit.
   */
  MONGODB_INPUT(true, true, true),
  /**
   * Any other step without inputs (file, generated rows, a MongoDB input that outputs JSON or runs a pipeline): a
   * source that takes no push-down.
   */
  OTHER_INPUT(true, false, true),
  /** Select, rename or remove fields. */
  SELECT_FIELDS(false, true, true),
  /** Drops rows by a condition: columns pass unchanged, but rows are not one for one. */
  FILTER_ROWS(false, true, false),
  /** Adds constant fields. */
  ADD_CONSTANTS(false, true, true),
  /** Sorts rows. */
  SORT(false, true, true),
  /** Adds computed fields; fields it does not write pass unchanged. */
  CALCULATOR(false, true, true),
  /** Passes rows unchanged (dummy, block-free copy). */
  PASS_THROUGH(false, true, true),
  /** Anything else: joins, lookups, aggregates, scripts. A barrier. */
  OTHER(false, false, false);

  private final boolean source;
  private final boolean pushable;
  private final boolean rowForRow;

  StepKind(boolean source, boolean pushable, boolean rowForRow) {
    this.source = source;
    this.pushable = pushable;
    this.rowForRow = rowForRow;
  }

  public boolean isSource() {
    return source;
  }

  /** For a source: takes push-down. For other steps: passes untouched columns through unchanged. */
  public boolean isPushable() {
    return pushable;
  }

  public boolean isRowForRow() {
    return rowForRow;
  }
}
