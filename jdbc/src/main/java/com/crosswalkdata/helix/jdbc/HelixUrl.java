package com.crosswalkdata.helix.jdbc;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

/**
 * A {@code jdbc:helix://server[:port][?option=value&...]} URL and the connection properties given with it. Options
 * may come from the URL or the properties (the properties win); an unknown option is refused, so a typo never goes
 * unnoticed.
 *
 * @param host            the Helix Data Services server
 * @param port            its Flight SQL port
 * @param options         the known options that were given, by lower-case name
 */
public record HelixUrl(String host, int port, Map<String, String> options) {

  public static final String PREFIX = "jdbc:helix:";
  /** The Flight SQL port when the URL names none. */
  public static final int DEFAULT_PORT = 32010;

  /** Every option, with what it does (also {@link java.sql.Driver#getPropertyInfo}). */
  public static final Map<String, String> OPTIONS = optionTable();

  private static Map<String, String> optionTable() {
    Map<String, String> o = new LinkedHashMap<>();
    o.put("project", "The project whose services unqualified names refer to; default: the server's default project");
    o.put("user", "User name, for sign-in with a password");
    o.put("password", "Password, for sign-in with a user name");
    o.put("token", "A Helix API token, instead of a user name and password");
    o.put("tls", "true (default) or false; false only works when the server listens on loopback without TLS");
    o.put("trustStore", "A Java trust store (PKCS12 or JKS) holding the server's certificate authority; default: the "
        + "JVM's trust store");
    o.put("trustStorePassword", "The trust store's password");
    o.put("tlsRootCerts", "A PEM file holding the server's certificate authority, instead of a trust store");
    o.put("maxRows", "The most rows any query returns, unless a statement asks for fewer (Statement.setMaxRows)");
    o.put("queryTimeout", "Seconds a query may take, unless a statement sets its own (Statement.setQueryTimeout)");
    return Map.copyOf(o);
  }

  private static final Map<String, String> BY_LOWER_CASE = lower();

  private static Map<String, String> lower() {
    Map<String, String> m = new LinkedHashMap<>();
    for (String k : OPTIONS.keySet()) m.put(k.toLowerCase(Locale.ROOT), k);
    return m;
  }

  public static boolean accepts(String url) {
    return url != null && url.regionMatches(true, 0, PREFIX, 0, PREFIX.length());
  }

  /** Parses the URL and merges the properties; refuses unknown options and malformed values. */
  public static HelixUrl parse(String url, Properties info) throws SQLException {
    if (!accepts(url)) throw new SQLException("not a Helix URL: expected " + PREFIX + "//server[:port]", "08001");
    String rest = url.substring(PREFIX.length());
    if (!rest.startsWith("//")) {
      throw new SQLException("a Helix URL looks like jdbc:helix://server[:port][?project=...]", "08001");
    }
    rest = rest.substring(2);
    String query = null;
    int q = rest.indexOf('?');
    if (q >= 0) {
      query = rest.substring(q + 1);
      rest = rest.substring(0, q);
    }
    if (rest.endsWith("/")) rest = rest.substring(0, rest.length() - 1);
    if (rest.contains("/")) {
      throw new SQLException("a Helix URL has no path: jdbc:helix://server[:port][?project=...]", "08001");
    }
    String host;
    int port = DEFAULT_PORT;
    if (rest.startsWith("[")) { // IPv6 literal
      int end = rest.indexOf(']');
      if (end < 0) throw new SQLException("unclosed [ in the server address", "08001");
      host = rest.substring(1, end);
      String after = rest.substring(end + 1);
      if (after.startsWith(":")) port = port(after.substring(1));
      else if (!after.isEmpty()) throw new SQLException("unexpected text after the server address", "08001");
    } else {
      int colon = rest.lastIndexOf(':');
      host = colon >= 0 ? rest.substring(0, colon) : rest;
      if (colon >= 0) port = port(rest.substring(colon + 1));
    }
    if (host.isBlank()) throw new SQLException("the URL names no server", "08001");

    Map<String, String> options = new LinkedHashMap<>();
    if (query != null && !query.isEmpty()) {
      for (String pair : query.split("&")) {
        if (pair.isEmpty()) continue;
        int eq = pair.indexOf('=');
        String name = decode(eq < 0 ? pair : pair.substring(0, eq));
        String value = eq < 0 ? "" : decode(pair.substring(eq + 1));
        put(options, name, value, "URL");
      }
    }
    if (info != null) {
      for (String name : info.stringPropertyNames()) put(options, name, info.getProperty(name), "properties");
    }
    HelixUrl u = new HelixUrl(host, port, Map.copyOf(options));
    u.check();
    return u;
  }

  private static void put(Map<String, String> options, String name, String value, String where) throws SQLException {
    String known = BY_LOWER_CASE.get(name.toLowerCase(Locale.ROOT));
    if (known == null) {
      throw new SQLException("unknown connection option '" + printable(name) + "' in the " + where + "; the options "
          + "are " + String.join(", ", List.copyOf(OPTIONS.keySet())), "08001");
    }
    if (value != null) options.put(known, value);
  }

  private void check() throws SQLException {
    String tls = options.get("tls");
    if (tls != null && !tls.equalsIgnoreCase("true") && !tls.equalsIgnoreCase("false")) {
      throw new SQLException("tls must be true or false", "08001");
    }
    boolean hasUser = options.containsKey("user") && !options.get("user").isEmpty();
    boolean hasToken = options.containsKey("token") && !options.get("token").isEmpty();
    if (hasUser && hasToken) {
      throw new SQLException("give either a user name and password or a token, not both", "28000");
    }
    if (!hasUser && !hasToken) {
      throw new SQLException("sign in with user and password, or with a Helix API token (token=...)", "28000");
    }
    nonNegative("maxRows");
    nonNegative("queryTimeout");
  }

  private void nonNegative(String name) throws SQLException {
    String v = options.get(name);
    if (v == null || v.isEmpty()) return;
    try {
      if (Long.parseLong(v) >= 0) return;
    } catch (NumberFormatException e) {
      // below
    }
    throw new SQLException(name + " must be a whole number, 0 or more", "08001");
  }

  private static int port(String text) throws SQLException {
    try {
      int p = Integer.parseInt(text);
      if (p > 0 && p < 65536) return p;
    } catch (NumberFormatException e) {
      // below
    }
    throw new SQLException("the port must be a number from 1 to 65535", "08001");
  }

  private static String decode(String s) {
    return URLDecoder.decode(s, StandardCharsets.UTF_8);
  }

  static String printable(String s) {
    StringBuilder b = new StringBuilder();
    for (char c : s.toCharArray()) {
      if (b.length() >= 64) return b + "…";
      b.append(Character.isISOControl(c) ? '?' : c);
    }
    return b.toString();
  }

  public String option(String name) {
    String v = options.get(name);
    return v == null || v.isEmpty() ? null : v;
  }

  public boolean tls() {
    return !"false".equalsIgnoreCase(options.get("tls"));
  }

  public long longOption(String name) {
    String v = option(name);
    return v == null ? 0 : Long.parseLong(v);
  }

  /** The URL without secrets, as DatabaseMetaData.getURL gives it. */
  public String display() {
    StringBuilder b = new StringBuilder(PREFIX).append("//")
        .append(host.contains(":") ? "[" + host + "]" : host).append(':').append(port);
    String p = option("project");
    if (p != null) b.append("?project=").append(p);
    return b.toString();
  }
}
