package com.crosswalkdata.helix.dataservices.catalog;

import static org.junit.jupiter.api.Assertions.*;

import com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType;
import org.junit.jupiter.api.Test;

class TypeMappingTest {

  private static SqlType map(PipelineFieldType t, Integer len, Integer prec) {
    return TypeMapping.map(new PipelineField("c", t, len, prec, false)).type();
  }

  @Test
  void designMappingTable() {
    assertEquals("VARCHAR(20)", map(PipelineFieldType.STRING, 20, null).sql());
    assertEquals("VARCHAR", map(PipelineFieldType.STRING, -1, null).sql());
    assertEquals("BIGINT", map(PipelineFieldType.INTEGER, 9, 0).sql());
    assertEquals("DOUBLE", map(PipelineFieldType.NUMBER, 10, 2).sql());
    assertEquals("DECIMAL(12,2)", map(PipelineFieldType.BIGNUMBER, 12, 2).sql());
    assertEquals("TIMESTAMP", map(PipelineFieldType.DATE, null, null).sql());
    assertEquals("TIMESTAMP(9)", map(PipelineFieldType.TIMESTAMP, null, null).sql());
    assertEquals("BOOLEAN", map(PipelineFieldType.BOOLEAN, null, null).sql());
    assertEquals("VARBINARY", map(PipelineFieldType.BINARY, null, null).sql());
    assertEquals("VARCHAR", map(PipelineFieldType.INTERNET_ADDRESS, 15, null).sql());
  }

  @Test
  void unknownDecimalPrecisionWidensWithWarning() {
    TypeMapping.Mapped m = TypeMapping.map(new PipelineField("amount", PipelineFieldType.BIGNUMBER, -1, 4, false));
    assertEquals("DECIMAL(38,4)", m.type().sql());
    assertEquals(1, m.warnings().size());
  }

  /** CWDI-658: a sum of a Group by has no scale. DECIMAL(38,0) made every value with decimals fail the query. */
  @Test
  void unknownScaleIsDoubleWithWarning() {
    for (Integer length : new Integer[] {null, -1, 12}) {
      for (Integer precision : new Integer[] {null, -1}) {
        TypeMapping.Mapped m = TypeMapping.map(new PipelineField("NEW_MRR", PipelineFieldType.BIGNUMBER, length,
            precision, true));
        assertEquals("DOUBLE", m.type().sql(), "length " + length + ", precision " + precision);
        assertEquals(1, m.warnings().size(), m.warnings().toString());
        assertTrue(m.warnings().get(0).startsWith("NEW_MRR: the number's scale is unknown; DOUBLE is used"),
            m.warnings().get(0));
      }
    }
    assertEquals("DECIMAL(12,0)", map(PipelineFieldType.BIGNUMBER, 12, 0).sql(), "a known scale 0 stays DECIMAL");
  }

  @Test
  void decimalAbove38IsRefused() {
    var e = assertThrows(IllegalArgumentException.class,
        () -> TypeMapping.map(new PipelineField("big", PipelineFieldType.BIGNUMBER, 50, 2, false)));
    assertTrue(e.getMessage().startsWith("HDS-TYPE"));
  }

  @Test
  void declaredNarrowings() {
    PipelineField i = PipelineField.of("q", PipelineFieldType.INTEGER);
    PipelineField d = PipelineField.of("d", PipelineFieldType.DATE);
    PipelineField ts = PipelineField.of("t", PipelineFieldType.TIMESTAMP);
    assertEquals("INTEGER", TypeMapping.map(i, TypeMapping.Declared.INTEGER).type().sql());
    assertEquals("SMALLINT", TypeMapping.map(i, TypeMapping.Declared.SMALLINT).type().sql());
    assertEquals("DATE", TypeMapping.map(d, TypeMapping.Declared.DATE).type().sql());
    assertEquals("TIME", TypeMapping.map(d, TypeMapping.Declared.TIME).type().sql());
    assertEquals("TIMESTAMP WITH TIME ZONE",
        TypeMapping.map(ts, TypeMapping.Declared.TIMESTAMP_WITH_TIME_ZONE).type().sql());
    assertThrows(IllegalArgumentException.class, () -> TypeMapping.map(d, TypeMapping.Declared.INTEGER));
    assertThrows(IllegalArgumentException.class,
        () -> TypeMapping.map(PipelineField.of("s", PipelineFieldType.STRING), TypeMapping.Declared.DATE));
  }

  @Test
  void sqlTextRoundTrips() {
    for (String s : new String[] {"VARCHAR", "VARCHAR(20)", "BIGINT", "INTEGER", "SMALLINT", "DOUBLE", "DECIMAL(12,2)",
        "DATE", "TIME", "TIMESTAMP", "TIMESTAMP(9)", "TIMESTAMP WITH TIME ZONE", "BOOLEAN", "VARBINARY"}) {
      assertEquals(s, SqlType.parse(s).sql());
    }
    assertEquals("DECIMAL(12,2)", SqlType.parse(" decimal( 12 , 2 ) ").sql());
    assertThrows(IllegalArgumentException.class, () -> SqlType.parse("NUMBER"));
    assertThrows(IllegalArgumentException.class, () -> SqlType.parse("DECIMAL(39,2)"));
    assertThrows(IllegalArgumentException.class, () -> SqlType.parse("BIGINT(5)"));
  }
}
