package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * One audit line per query (design section 10, CWDI-498), written as each query is recorded in the history, so both
 * always agree. The line names the user, the services and their pinned versions, the outcome, rows, bytes, time, a
 * push-down summary and the SQL's hash. It never holds values or the SQL text.
 */
final class QueryAudit implements QueryHistory {

  static final String TYPE = "data-service-query";
  /** Outcomes where the server said no (limits, access), as opposed to a query that broke. */
  private static final Set<String> REFUSALS = Set.of("HDS-BUSY", "HDS-RESOURCES", "HDS-ROW-LIMIT", "HDS-ACCESS",
      "HDS-NOT-FOUND", "HDS-PERMISSION");

  private final QueryHistory history;
  private final HelixServer server;

  QueryAudit(QueryHistory history, HelixServer server) {
    this.history = history;
    this.server = server;
  }

  @Override
  public void record(Entry e) {
    try {
      history.record(e);
    } finally {
      server.audit(TYPE, outcome(e.outcome()), e.user(), target(e), detail(e));
    }
  }

  @Override
  public List<Entry> read(Instant from, Instant to, String user, int limit) {
    return history.read(from, to, user, limit);
  }

  static HelixServer.AuditOutcome outcome(String code) {
    // a result cut at a row limit (CWDI-517) was still answered as the service allows; the detail names the outcome
    if (code == null || code.equals("OK") || code.startsWith("WARN-")) return HelixServer.AuditOutcome.OK;
    return REFUSALS.contains(code) ? HelixServer.AuditOutcome.REFUSED : HelixServer.AuditOutcome.FAILED;
  }

  /** The services and versions, such as {@code main.orders@v:3, main.customers@sha256:ab…}. */
  static String target(Entry e) {
    if (e.scans().isEmpty()) return "data services";
    return e.scans().stream().map(s -> s.service() + (s.version() == null ? "" : "@" + s.version()))
        .collect(Collectors.joining(", "));
  }

  /**
   * How the result cache served the query's scans (CWDI-497): {@code hit}, {@code shared} (read a scan another query
   * started), {@code miss}, {@code off}; one per scan, in order. {@code none} for a query without scans.
   */
  static String cache(Entry e) {
    if (e.scans().isEmpty()) return "none";
    return e.scans().stream().map(s -> s.cache() == null ? "off" : s.cache()).collect(Collectors.joining(","));
  }

  static String detail(Entry e) {
    StringBuilder b = new StringBuilder();
    b.append("query=").append(e.queryId()).append(" outcome=").append(e.outcome())
        .append(" rows=").append(e.rows()).append(" bytes=").append(e.bytes())
        .append(" ms=").append(e.millis()).append(" queueMs=").append(e.queueMillis())
        .append(" cache=").append(cache(e));
    if (e.spillBytes() > 0) b.append(" spillBytes=").append(e.spillBytes());
    if (!e.scans().isEmpty()) {
      b.append(" pushDown=[").append(e.scans().stream().map(s -> s.service() + ": " + s.filtersPushed() + " filters"
          + (s.limit() == null ? "" : ", limit") + (s.notPushed().isEmpty() ? "" : ", " + s.notPushed().size()
          + " not pushed") + ", " + s.rowsRead() + " rows read").collect(Collectors.joining("; "))).append(']');
    }
    if (e.sqlHash() != null) b.append(" sql=").append(e.sqlHash());
    return b.toString();
  }
}
