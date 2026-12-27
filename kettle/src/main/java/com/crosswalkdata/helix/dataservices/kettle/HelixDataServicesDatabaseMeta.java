package com.crosswalkdata.helix.dataservices.kettle;

import org.pentaho.di.core.database.BaseDatabaseMeta;
import org.pentaho.di.core.database.DatabaseInterface;
import org.pentaho.di.core.database.DatabaseMeta;
import org.pentaho.di.core.database.GenericDatabaseMeta;
import org.pentaho.di.core.plugins.DatabaseMetaPlugin;
import org.pentaho.di.core.row.ValueMetaInterface;

/**
 * The "Helix Data Services" connection type, so a pipeline can read a published service with a Table input step
 * (design section 4, "Pipeline connection type"). It speaks the thin driver's URL, {@code jdbc:helix://host:port},
 * with the database name as the project.
 * <p>
 * It is a database plugin, not part of Kettle itself, so Kettle loads the driver from this plugin's own folder
 * ({@code lib/helix-jdbc-*.jar}) with this plugin's class loader; the driver is never in the web application's or
 * Kettle's own library folder. The Helix server stages this folder into its Kettle plugins, and Tray workers get it
 * through plugin sync.
 * <p>
 * Helix is read-only: the statements Kettle makes for creating or changing tables are the generic ones, and the
 * server refuses them.
 */
@DatabaseMetaPlugin(type = HelixDataServicesDatabaseMeta.TYPE, typeDescription = "Helix Data Services")
public class HelixDataServicesDatabaseMeta extends BaseDatabaseMeta implements DatabaseInterface {

  public static final String TYPE = "HELIXDATASERVICES";
  public static final String DRIVER = "com.crosswalkdata.helix.jdbc.HelixDriver";
  public static final int DEFAULT_PORT = 32010;

  private final GenericDatabaseMeta generic = new GenericDatabaseMeta();

  @Override
  public int[] getAccessTypeList() {
    return new int[] {DatabaseMeta.TYPE_ACCESS_NATIVE};
  }

  @Override
  public int getDefaultDatabasePort() {
    return getAccessType() == DatabaseMeta.TYPE_ACCESS_NATIVE ? DEFAULT_PORT : -1;
  }

  @Override
  public String getDriverClass() {
    return DRIVER;
  }

  /** {@code jdbc:helix://host[:port][?project=<database name>]}; options are added with {@code &}. */
  @Override
  public String getURL(String hostname, String port, String databaseName) {
    StringBuilder url = new StringBuilder("jdbc:helix://").append(hostname == null ? "" : hostname.trim());
    if (port != null && !port.isBlank() && !port.trim().equals("-1")) url.append(':').append(port.trim());
    if (databaseName != null && !databaseName.isBlank()) {
      url.append("?project=").append(java.net.URLEncoder.encode(databaseName.trim(),
          java.nio.charset.StandardCharsets.UTF_8));
    }
    return url.toString();
  }

  @Override
  public String getExtraOptionIndicator() {
    return "?";
  }

  @Override
  public String getExtraOptionSeparator() {
    return "&";
  }

  @Override
  public String getExtraOptionValueSeparator() {
    return "=";
  }

  @Override
  public String getExtraOptionsHelpText() {
    return "https://github.com/rmansoor/helix-data-services/blob/main/docs/jdbc.md";
  }

  @Override
  public String[] getUsedLibraries() {
    return new String[] {"helix-jdbc.jar"};
  }

  // --- what Helix is: read-only SQL over projects (schemas) and services (views), standard quoting

  @Override
  public boolean supportsSchemas() {
    return true;
  }

  @Override
  public boolean supportsCatalogs() {
    return false;
  }

  @Override
  public boolean supportsTransactions() {
    return false;
  }

  @Override
  public boolean isRequiringTransactionsOnQueries() {
    return false;
  }

  @Override
  public boolean supportsSequences() {
    return false;
  }

  @Override
  public boolean supportsSynonyms() {
    return false;
  }

  @Override
  public boolean supportsBitmapIndex() {
    return false;
  }

  @Override
  public boolean supportsAutoInc() {
    return false;
  }

  @Override
  public boolean supportsBooleanDataType() {
    return true;
  }

  @Override
  public boolean supportsTimestampDataType() {
    return true;
  }

  @Override
  public boolean supportsSetMaxRows() {
    return true;
  }

  @Override
  public boolean supportsPreparedStatementMetadataRetrieval() {
    return true;
  }

  @Override
  public boolean supportsRepository() {
    return false;
  }

  @Override
  public String getLimitClause(int nrRows) {
    return " LIMIT " + nrRows;
  }

  /** The fields of a service without reading it: LIMIT 0 reaches the scan as a limit, so no pipeline rows are read. */
  @Override
  public String getSQLQueryFields(String tableName) {
    return "SELECT * FROM " + tableName + " LIMIT 0";
  }

  @Override
  public String getSQLTableExists(String tablename) {
    return getSQLQueryFields(tablename);
  }

  @Override
  public String getSQLColumnExists(String columnname, String tablename) {
    return "SELECT " + columnname + " FROM " + tablename + " LIMIT 0";
  }

  // --- statements Helix refuses (read-only); generic text so Kettle's SQL dialogs still show something

  @Override
  public String getFieldDefinition(ValueMetaInterface v, String tk, String pk, boolean useAutoinc,
                                   boolean addFieldName, boolean addCr) {
    return generic.getFieldDefinition(v, tk, pk, useAutoinc, addFieldName, addCr);
  }

  @Override
  public String getAddColumnStatement(String tablename, ValueMetaInterface v, String tk, boolean useAutoinc,
                                      String pk, boolean semicolon) {
    return generic.getAddColumnStatement(tablename, v, tk, useAutoinc, pk, semicolon);
  }

  @Override
  public String getModifyColumnStatement(String tablename, ValueMetaInterface v, String tk, boolean useAutoinc,
                                         String pk, boolean semicolon) {
    return generic.getModifyColumnStatement(tablename, v, tk, useAutoinc, pk, semicolon);
  }
}
