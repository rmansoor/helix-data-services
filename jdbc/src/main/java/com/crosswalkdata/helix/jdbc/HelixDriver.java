package com.crosswalkdata.helix.jdbc;

import java.io.IOException;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * The Helix JDBC driver: {@code jdbc:helix://server[:port][?project=...]}, a thin client for Helix Data Services
 * over Arrow Flight SQL (CWDI-495). It holds no pipeline engine: queries run on the server.
 *
 * <p>Sign in with {@code user} and {@code password}, or with a Helix API {@code token}. TLS is on unless
 * {@code tls=false} (which the server only allows on loopback). Unknown options are refused. Every query carries a
 * gRPC deadline when a query timeout is set, so the server stops it in time, and the row limit of
 * {@link java.sql.Statement#setMaxRows}, so the server reads no more than it needs.
 *
 * <p>The JVM needs {@code --add-opens=java.base/java.nio=ALL-UNNAMED} (Apache Arrow).
 */
public final class HelixDriver implements Driver {

  public static final String VERSION = version();
  private static final int[] MAJOR_MINOR = majorMinor(VERSION);

  static {
    try {
      DriverManager.registerDriver(new HelixDriver());
    } catch (SQLException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  @Override
  public Connection connect(String url, Properties info) throws SQLException {
    if (!acceptsURL(url)) return null; // JDBC: another driver's URL
    return HelixConnection.open(HelixUrl.parse(url, info));
  }

  @Override
  public boolean acceptsURL(String url) {
    return HelixUrl.accepts(url);
  }

  @Override
  public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
    List<DriverPropertyInfo> out = new ArrayList<>();
    for (Map.Entry<String, String> o : HelixUrl.OPTIONS.entrySet()) {
      DriverPropertyInfo p = new DriverPropertyInfo(o.getKey(), info == null || o.getKey().contains("assword")
          ? null : info.getProperty(o.getKey()));
      p.description = o.getValue();
      p.required = false;
      if (o.getKey().equals("tls")) p.choices = new String[] {"true", "false"};
      out.add(p);
    }
    return out.toArray(new DriverPropertyInfo[0]);
  }

  @Override
  public int getMajorVersion() {
    return MAJOR_MINOR[0];
  }

  @Override
  public int getMinorVersion() {
    return MAJOR_MINOR[1];
  }

  /** Not JDBC compliant in the strict sense: no updates, no transactions, no stored procedures. */
  @Override
  public boolean jdbcCompliant() {
    return false;
  }

  @Override
  public Logger getParentLogger() throws SQLFeatureNotSupportedException {
    throw new SQLFeatureNotSupportedException("the Helix driver doesn't log through java.util.logging");
  }

  private static String version() {
    try (InputStream in = HelixDriver.class.getResourceAsStream("version.properties")) {
      Properties p = new Properties();
      if (in != null) p.load(in);
      return p.getProperty("version", "0.0.0");
    } catch (IOException e) {
      return "0.0.0";
    }
  }

  static int[] majorMinor(String version) {
    String[] parts = version.split("[.-]");
    int[] mm = new int[2];
    for (int i = 0; i < 2 && i < parts.length; i++) {
      try {
        mm[i] = Integer.parseInt(parts[i]);
      } catch (NumberFormatException e) {
        mm[i] = 0;
      }
    }
    return mm;
  }

  /** {@code java -jar helix-jdbc.jar}: says what this is and how to use it. */
  public static void main(String[] args) {
    System.out.println("Helix JDBC driver " + VERSION + " (com.crosswalkdata.helix.jdbc.HelixDriver)");
    System.out.println("URL: jdbc:helix://server[:port][?project=<name>]   default port " + HelixUrl.DEFAULT_PORT);
    System.out.println("Options:");
    HelixUrl.OPTIONS.forEach((k, v) -> System.out.println("  " + k + ": " + v));
    System.out.println("The JVM needs --add-opens=java.base/java.nio=ALL-UNNAMED");
  }
}
