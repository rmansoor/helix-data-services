package com.crosswalkdata.helix.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.crosswalkdata.helix.dataservices.flight.HelixFlightSqlProducer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLWarning;
import org.junit.jupiter.api.Test;

/** CWDI-517: the driver reads the warning in the server's end record, exactly as the server writes it. */
class EndRecordTest {

  @Test
  void theServersWarningBecomesAnSqlWarning() {
    SQLWarning w = EndRecord.warning(HelixFlightSqlProducer.endJson(7, 300, 2, 15,
        "the result is cut: the scan of main.\"o\" stopped \u00e9"));
    assertEquals("WARN-ROW-LIMIT: the result is cut: the scan of main.\"o\" stopped \u00e9", w.getMessage());
    assertEquals("01000", w.getSQLState());
  }

  @Test
  void noWarningWithoutOne() {
    assertNull(EndRecord.warning(HelixFlightSqlProducer.endJson(7, 300, 2, 15, null)));
    assertNull(EndRecord.warning(null));
    assertNull(EndRecord.warning("{\"warning\":{\"code\":\"X\"}}".getBytes(StandardCharsets.UTF_8)),
        "only the end record counts");
  }
}
