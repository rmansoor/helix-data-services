package com.crosswalkdata.helix.dataservices.engine;

import java.time.Instant;
import java.util.List;

/**
 * What happened to each query (design 5.3 and 12, CWDI-499): its plan, push-down decisions, timings, row counts and
 * outcome. The query's own state is gone when it ends; this record stays for the retention time. It holds no values:
 * not the rows, not the parameters' values.
 */
public interface QueryHistory {

  /**
   * One scan of a query.
   *
   * @param version the pipeline version the service is pinned to (CWDI-498: the audit names services and versions)
   * @param cache   how the result cache served it: hit, shared (read a fill another query started), miss, off; null
   *                without a cache (CWDI-497)
   */
  record Scan(String service, long rowsRead, boolean finished, String pushDown, List<String> notPushed, Long limit,
              int filtersPushed, String version, String cache) {
    public Scan(String service, long rowsRead, boolean finished, String pushDown, List<String> notPushed, Long limit,
                int filtersPushed) {
      this(service, rowsRead, finished, pushDown, notPushed, limit, filtersPushed, null, null);
    }

    public Scan(String service, long rowsRead, boolean finished, String pushDown, List<String> notPushed, Long limit,
                int filtersPushed, String version) {
      this(service, rowsRead, finished, pushDown, notPushed, limit, filtersPushed, version, null);
    }
  }

  /**
   * One query.
   *
   * @param queryId     the engine's query id
   * @param user        who ran it
   * @param started     when it was asked for
   * @param queueMillis how long it waited to start (admission)
   * @param millis      from asked for to ended
   * @param rows        rows sent to the client
   * @param outcome     {@code OK} or the error code, such as {@code HDS-BUSY} or {@code HDS-ROW-LIMIT}
   * @param message     the error's message; null when OK
   * @param plan        the plan as EXPLAIN shows it (SQL as planned, scans, what was and wasn't pushed down)
   * @param spillBytes  the most the executor spilled to disk
   * @param scans       each scan
   * @param bytes       Arrow bytes sent to the client
   * @param sqlHash     {@code sha256:} and the hex SHA-256 of the client's SQL text, so the same query can be found
   *                    again without keeping its values (CWDI-498)
   */
  record Entry(long queryId, String user, Instant started, long queueMillis, long millis, long rows, String outcome,
               String message, String plan, long spillBytes, List<Scan> scans, long bytes, String sqlHash) {
    public Entry {
      scans = scans == null ? List.of() : List.copyOf(scans);
    }

    public Entry(long queryId, String user, Instant started, long queueMillis, long millis, long rows, String outcome,
                 String message, String plan, long spillBytes, List<Scan> scans) {
      this(queryId, user, started, queueMillis, millis, rows, outcome, message, plan, spillBytes, scans, 0, null);
    }
  }

  /** Keeps one entry; never throws (a history that can't be written must not fail the query). */
  void record(Entry entry);

  /**
   * Entries from {@code from} to {@code to}, newest first.
   *
   * @param user  only this user's queries; null for all
   * @param limit at most this many
   */
  List<Entry> read(Instant from, Instant to, String user, int limit);

  /** Keeps nothing. */
  QueryHistory NONE = new QueryHistory() {
    @Override
    public void record(Entry entry) {
    }

    @Override
    public List<Entry> read(Instant from, Instant to, String user, int limit) {
      return List.of();
    }
  };
}
