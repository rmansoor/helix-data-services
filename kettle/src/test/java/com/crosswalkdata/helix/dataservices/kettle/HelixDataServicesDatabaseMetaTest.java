package com.crosswalkdata.helix.dataservices.kettle;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.pentaho.di.core.database.DatabaseMeta;
import org.pentaho.di.core.plugins.DatabaseMetaPlugin;

class HelixDataServicesDatabaseMetaTest {

  final HelixDataServicesDatabaseMeta meta = new HelixDataServicesDatabaseMeta();

  @Test
  void isADatabasePluginWithTheThinDriver() {
    DatabaseMetaPlugin a = HelixDataServicesDatabaseMeta.class.getAnnotation(DatabaseMetaPlugin.class);
    assertNotNull(a);
    assertEquals("HELIXDATASERVICES", a.type());
    assertEquals("Helix Data Services", a.typeDescription());
    assertEquals("com.crosswalkdata.helix.jdbc.HelixDriver", meta.getDriverClass());
    assertArrayEquals(new int[] {DatabaseMeta.TYPE_ACCESS_NATIVE}, meta.getAccessTypeList());
  }

  @Test
  void theDatabaseNameIsTheProject() {
    assertEquals("jdbc:helix://helix.example.com:32010?project=sales", meta.getURL("helix.example.com", "32010", "sales"));
    assertEquals("jdbc:helix://helix.example.com:7711", meta.getURL("helix.example.com", "7711", ""));
    assertEquals("jdbc:helix://h", meta.getURL("h", "", null));
    assertEquals("jdbc:helix://h:1?project=a+b", meta.getURL("h", "1", "a b"));
  }

  @Test
  void optionsAreQueryParameters() {
    assertEquals("?", meta.getExtraOptionIndicator());
    assertEquals("&", meta.getExtraOptionSeparator());
    assertEquals("=", meta.getExtraOptionValueSeparator());
  }

  @Test
  void readOnlyAndNoTransactionsForQueries() {
    assertFalse(meta.isRequiringTransactionsOnQueries());
    assertFalse(meta.supportsTransactions());
    assertTrue(meta.supportsSchemas());
    assertFalse(meta.supportsSequences());
    assertEquals(" LIMIT 10", meta.getLimitClause(10));
    assertEquals("SELECT * FROM main.orders LIMIT 0", meta.getSQLQueryFields("main.orders"));
  }
}
