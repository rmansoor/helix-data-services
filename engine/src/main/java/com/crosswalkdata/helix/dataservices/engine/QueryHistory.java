package com.crosswalkdata.helix.dataservices.engine;

import java.time.Instant;
import java.util.List;

/**
 * What happened to each query (design 5.3 and 12, CWDI-499): its plan, push-down decisions, timings, row counts and
 * outcome. The query's own state is gone when it ends; this record stays for the retention time. It holds no values:
 * not the rows, not the parameters' values.
 */
public interface QueryHistory {

  /** One scan of a query. */
  record Scan(String service, long rowsRead, boolean finished, String pushDown, List<String> notPushed, Long limit,
              int filtersPushed) {}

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
   */
  record Entry(long queryId, String user, Instant started, long queueMillis, long millis, long rows, String outcome,
               String message, String plan, long spillBytes, List<Scan> scans) {
    public Entry {
      scans = scans == null ? List.of() : List.copyOf(scans);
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
