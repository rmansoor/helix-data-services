package com.crosswalkdata.helix.dataservices.engine;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** CWDI-499: the query history keeps what happened for the retention time, newest first, and never fails a query. */
class FileQueryHistoryTest {
  @TempDir Path dir;

  static QueryHistory.Entry entry(long id, String user, Instant at, String outcome) {
    return new QueryHistory.Entry(id, user, at, 3, 40, 12, outcome, outcome.equals("OK") ? null : "why",
        "-- logical plan\nLogicalProject", 0, List.of(new QueryHistory.Scan("main.orders", 100, true, "applied",
        List.of("LIMIT (not a literal)"), 500L, 1)));
  }

  @Test
  void entriesComeBackNewestFirstWithEverythingKept() throws Exception {
    Instant now = Instant.parse("2026-12-27T18:00:00Z");
    FileQueryHistory h = new FileQueryHistory(dir, 30, Clock.fixed(now, ZoneOffset.UTC));
    h.record(entry(1, "ann", now.minusSeconds(30), "OK"));
    h.record(entry(2, "bob", now.minusSeconds(20), "HDS-BUSY"));
    h.record(entry(3, "ann", now.minusSeconds(10), "HDS-ROW-LIMIT"));

    List<QueryHistory.Entry> all = h.read(now.minus(Duration.ofHours(1)), now, null, 10);
    assertEquals(List.of(3L, 2L, 1L), all.stream().map(QueryHistory.Entry::queryId).toList());
    QueryHistory.Entry e = all.get(2);
    assertEquals("ann", e.user());
    assertEquals(now.minusSeconds(30), e.started());
    assertEquals(3, e.queueMillis());
    assertEquals(12, e.rows());
    assertEquals("OK", e.outcome());
    assertTrue(e.plan().contains("LogicalProject"));
    assertEquals("applied", e.scans().get(0).pushDown());
    assertEquals(List.of("LIMIT (not a literal)"), e.scans().get(0).notPushed());
    assertEquals(500L, e.scans().get(0).limit());

    assertEquals(List.of(3L, 1L), h.read(now.minus(Duration.ofHours(1)), now, "ann", 10).stream()
        .map(QueryHistory.Entry::queryId).toList());
    assertEquals(1, h.read(now.minus(Duration.ofHours(1)), now, null, 1).size());
    assertEquals(List.of(3L), h.read(now.minusSeconds(15), now, null, 10).stream()
        .map(QueryHistory.Entry::queryId).toList());
  }

  @Test
  void daysPastTheRetentionAreDeleted() throws Exception {
    Instant day1 = Instant.parse("2026-11-01T12:00:00Z");
    new FileQueryHistory(dir, 30, Clock.fixed(day1, ZoneOffset.UTC)).record(entry(1, "ann", day1, "OK"));
    Instant day30 = day1.plus(Duration.ofDays(29));
    FileQueryHistory h30 = new FileQueryHistory(dir, 30, Clock.fixed(day30, ZoneOffset.UTC));
    assertEquals(1, h30.read(day1.minusSeconds(60), day30, null, 10).size(), "30 days are kept");
    Instant day31 = day1.plus(Duration.ofDays(30));
    FileQueryHistory h31 = new FileQueryHistory(dir, 30, Clock.fixed(day31, ZoneOffset.UTC));
    assertTrue(h31.read(day1.minusSeconds(60), day31, null, 10).isEmpty(), "older ones are gone");
    assertFalse(Files.exists(dir.resolve("queries-2026-11-01.jsonl")));
  }

  @Test
  void aLongPlanIsCutAndABrokenLineIsSkipped() throws Exception {
    Instant now = Instant.parse("2026-12-27T18:00:00Z");
    FileQueryHistory h = new FileQueryHistory(dir, 30, Clock.fixed(now, ZoneOffset.UTC));
    QueryHistory.Entry big = new QueryHistory.Entry(9, "ann", now, 0, 1, 0, "OK", null, "x".repeat(20_000), 0,
        List.of());
    h.record(big);
    Files.writeString(dir.resolve("queries-2026-12-27.jsonl"), "{\"queryId\":10,\"user\":\"cut off by a cra\n",
        java.nio.file.StandardOpenOption.APPEND);
    List<QueryHistory.Entry> got = h.read(now.minusSeconds(60), now, null, 10);
    assertEquals(1, got.size());
    assertTrue(got.get(0).plan().length() < FileQueryHistory.MAX_PLAN + 10);
  }
}
