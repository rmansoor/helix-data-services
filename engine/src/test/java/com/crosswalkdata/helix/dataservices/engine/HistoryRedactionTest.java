package com.crosswalkdata.helix.dataservices.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;
import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;

/** CWDI-499: the query history keeps the shape of a query, never its values. */
class HistoryRedactionTest {

  @Test
  void literalsInSqlAndPlansBecomeMarks() {
    assertEquals("SELECT \"ssn\", t1.x FROM hds_s0_people WHERE \"ssn\" = '?' AND age > ? AND d = DATE '?' LIMIT ?",
        HistoryRedaction.sql(
            "SELECT \"ssn\", t1.x FROM hds_s0_people WHERE \"ssn\" = '123-45-6789' AND age > 42 AND d = DATE '2024-01-31' LIMIT 10"));
    assertEquals("LogicalFilter(condition=[AND(=($3, '?'), >($2, ?:BIGINT), <($5, ?), SEARCH($1, Sarg['?', '?']))])",
        HistoryRedaction.sql(
            "LogicalFilter(condition=[AND(=($3, 'O''Brien'), >($2, 100:BIGINT), <($5, 2024-01-31), SEARCH($1, Sarg['A', 'B']))])"));
    assertEquals("LogicalAggregate(group=[{0, 1}], EXPR$0=[COUNT()]) CAST($0):DECIMAL(10, 2) _UTF-16LE'?' -?, ?",
        HistoryRedaction.sql("LogicalAggregate(group=[{0, 1}], EXPR$0=[COUNT()]) CAST($0):DECIMAL(10, 2) _UTF-16LE'x' -5, 1.5E3"));
    assertNull(HistoryRedaction.sql(null));
  }

  @Test
  void messagesLoseQuotedValuesOnly() {
    assertEquals("Could not convert string '?' to INT32; all 16 query slots",
        HistoryRedaction.message("Could not convert string 'EAST' to INT32; all 16 query slots"));
  }

  /** CWDI-621: an apostrophe inside a word is text; quoted values still go. */
  @Test
  void messagesKeepTheirWords() {
    assertEquals("refused as a run of the server: You don't have permission to run pipelines.",
        HistoryRedaction.message("refused as a run of the server: You don't have permission to run pipelines."));
    assertEquals("The scan couldn't start on the worker; its log says why. The worker's answer broke off",
        HistoryRedaction.message("The scan couldn't start on the worker; its log says why. The worker's answer broke off"));
    assertEquals("we'll see they're here, I'd say I'm sure they've gone",
        HistoryRedaction.message("we'll see they're here, I'd say I'm sure they've gone"));
    // a value right after a word, or a quote that only looks like an ending, is still hidden
    assertEquals("value x'?' and region = '?' and code '?'",
        HistoryRedaction.message("value x'4142' and region = 'East' and code 's1'"));
    assertEquals("Couldn't convert '?' for the worker's column",
        HistoryRedaction.message("Couldn't convert 'O''Brien' for the worker's column"));
  }

  @Test
  void pushDownKeepsItsShapeWithoutValues() {
    String json = "{\"step\":\"Read\",\"columns\":[\"ssn\"],\"filters\":[{\"column\":\"ssn\",\"op\":\"EQ\",\"values\":[\"123-45-6789\"]},"
        + "{\"op\":\"OR\",\"terms\":[{\"column\":\"age\",\"op\":\"IN\",\"values\":[41,42]}]}],\"limit\":5}";
    String out = HistoryRedaction.pushDown(json);
    assertFalse(out.contains("6789") || out.contains("41") || out.contains("42"), out);
    assertTrue(out.contains("\"values\":[\"?\"]") && out.contains("\"values\":[\"?\",\"?\"]") && out.contains("\"limit\":5"), out);
    assertNull(HistoryRedaction.pushDown("not json"));
  }

  @Test
  void pushedFiltersShowValuesQuotedOrNotAtAll() {
    var eq = new ScanRequest.PushedFilter("ssn", ScanRequest.Op.EQ, List.of("123-45-6789"));
    var in = new ScanRequest.PushedFilter("d", ScanRequest.Op.IN, List.of(LocalDate.of(2024, 1, 31), "it's"));
    var or = ScanRequest.PushedFilter.or(List.of(eq, new ScanRequest.PushedFilter("age", ScanRequest.Op.GT, List.of(42))));
    assertEquals("ssn = '123-45-6789'", eq.toString());
    assertEquals("d IN ['2024-01-31', 'it''s']", in.toString());
    assertEquals("ssn = ?", eq.withoutValues().toString());
    assertEquals("d IN [?, ?]", in.withoutValues().toString());
    assertEquals("(ssn = ?) OR (age > ?)", or.withoutValues().toString());
  }
}
