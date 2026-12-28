package com.crosswalkdata.helix.dataservices.server;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.function.UnaryOperator;

/**
 * The administrator's settings, from {@code system/helix-data-services/data-services.properties}. Unknown keys and
 * bad values are refused when the plugin starts, so a typo never goes unnoticed. Secrets (the Tray token) may be
 * stored in the server's {@code ENC:} form.
 *
 * @param enabled          whether the Flight SQL endpoint starts
 * @param host             the address it listens on
 * @param port             its port (Flight SQL, own listener; Q8)
 * @param certificateChain PEM certificate chain for TLS
 * @param privateKey       PEM private key for TLS
 * @param projects         the projects (SQL schemas) besides {@code main}
 * @param slots            queries that may run at once
 * @param memoryLimit      memory per query (executor limit), such as {@code 512MB}
 * @param maxTempSize      disk spill per query, such as {@code 8GB}
 * @param threads          executor threads per query
 * @param statementTimeout timeout for a query that sets none
 * @param refresh          how often the catalog looks for changed definition files in the repository
 * @param tray             Tray's URL, or null when scans are not configured
 * @param trayToken        the Tray token the server submits scans with, or null
 * @param trayRepository   the repository name workers read pipelines from, or null for the worker's own
 * @param scanMaxRows      the most rows one scan may return (at most Tray's {@code tray.rows.max-rows})
 * @param scanMaxBytes     the most bytes one scan may return
 * @param scanMaxSeconds   the most time one scan may take
 * @param scanStartTimeout how long to wait for Tray to start a scan
 * @param scanSource       {@code auto}: scans are runs of this server when it offers them (CWDI-513), else go to
 *                         {@code tray.url}; {@code tray}: always to {@code tray.url}
 * @param maxPerUser       queries one user may run at once; 0 for no limit of its own (CWDI-499)
 * @param maxPerService    queries that may read one service at once; 0 for no limit of its own
 * @param queueTimeout     how long a query waits to start before HDS-BUSY
 * @param idleStream       a query whose client reads none of its rows for this long is stopped (HDS-TIMEOUT); zero for
 *                         no limit
 * @param historyDays      how many days the query history keeps
 * @param cacheEnabled     whether scans are cached on disk (CWDI-497, design 5.5)
 * @param cacheBudget      the most disk the cache may take, in bytes
 * @param cacheMaxEntry    the largest single entry, in bytes; a bigger scan is served uncached
 * @param cacheTtl         the TTL of a service that sets none
 * @param cacheMaxTtl      the longest TTL any service may have
 */
public record PluginSettings(boolean enabled, String host, int port, Path certificateChain, Path privateKey,
                             List<String> projects, int slots, String memoryLimit, String maxTempSize, int threads,
                             Duration statementTimeout, Duration refresh, URI tray, String trayToken,
                             String trayRepository, long scanMaxRows, long scanMaxBytes, int scanMaxSeconds,
                             Duration scanStartTimeout, String scanSource, int maxPerUser, int maxPerService,
                             Duration queueTimeout, Duration idleStream, int historyDays, boolean cacheEnabled,
                             long cacheBudget, long cacheMaxEntry, Duration cacheTtl, Duration cacheMaxTtl) {

  public static final String FILE = "data-services.properties";

  static final Set<String> KEYS = Set.of("flight.enabled", "flight.host", "flight.port", "tls.certificate",
      "tls.privateKey", "projects", "engine.slots", "engine.memory", "engine.temp", "engine.threads",
      "engine.timeoutSeconds", "catalog.refreshSeconds", "tray.url", "tray.token", "tray.repository",
      "scan.maxRows", "scan.maxBytes", "scan.maxSeconds", "scan.startTimeoutSeconds",
      "scan.source", "engine.maxPerUser", "engine.maxPerService", "engine.queueSeconds",
      "flight.idleStreamSeconds", "history.days", "cache.enabled", "cache.budget", "cache.maxEntry",
      "cache.ttlSeconds", "cache.maxTtlSeconds");

  /** The token is never part of the text form. */
  @Override
  public String toString() {
    return "PluginSettings[enabled=" + enabled + ", " + host + ":" + port + ", projects=" + projects + ", slots="
        + slots + ", memory=" + memoryLimit + ", tray=" + tray + (trayToken == null ? "" : " (token set)") + "]";
  }

  /**
   * Reads the settings.
   *
   * @param p       the properties file's contents
   * @param folder  the plugin's folder: relative TLS paths are resolved against it
   * @param decrypt turns an {@code ENC:} value into the secret
   */
  public static PluginSettings from(Properties p, Path folder, UnaryOperator<String> decrypt) {
    List<String> unknown = new ArrayList<>();
    for (String k : p.stringPropertyNames()) {
      if (!KEYS.contains(k)) unknown.add(k);
    }
    if (!unknown.isEmpty()) {
      throw new IllegalArgumentException("unknown setting(s) in " + FILE + ": " + String.join(", ", unknown.stream()
          .sorted().toList()));
    }
    boolean enabled = bool(p, "flight.enabled", false);
    String host = text(p, "flight.host", "0.0.0.0");
    int port = (int) number(p, "flight.port", 32010, 1, 65_535);
    Path cert = path(p, "tls.certificate", folder);
    Path key = path(p, "tls.privateKey", folder);
    if (enabled && (cert == null || key == null)) {
      throw new IllegalArgumentException("flight.enabled=true needs tls.certificate and tls.privateKey: Helix Data "
          + "Services only listens with TLS");
    }
    List<String> projects = new ArrayList<>();
    for (String name : text(p, "projects", "").split(",")) {
      if (!name.isBlank()) projects.add(name.trim());
    }
    String tray = text(p, "tray.url", "");
    URI trayUrl = null;
    if (!tray.isEmpty()) {
      trayUrl = URI.create(tray);
      String scheme = trayUrl.getScheme() == null ? "" : trayUrl.getScheme().toLowerCase(Locale.ROOT);
      if (!scheme.equals("https") && !scheme.equals("http")) {
        throw new IllegalArgumentException("tray.url must be an http(s) URL");
      }
    }
    String token = text(p, "tray.token", "");
    if (!token.isEmpty()) token = decrypt.apply(token);
    if (trayUrl != null && (token == null || token.isEmpty())) {
      throw new IllegalArgumentException("tray.url is set but tray.token is empty");
    }
    String repository = text(p, "tray.repository", "");
    String source = text(p, "scan.source", "auto").toLowerCase(Locale.ROOT);
    if (!source.equals("auto") && !source.equals("tray")) {
      throw new IllegalArgumentException("scan.source must be auto or tray");
    }
    if (source.equals("tray") && trayUrl == null) {
      throw new IllegalArgumentException("scan.source=tray needs tray.url and tray.token");
    }
    long budget = size(p, "cache.budget", 2L << 30, 1L << 20, 1L << 42);
    long maxEntry = size(p, "cache.maxEntry", budget / 4, 1L << 10, 1L << 42);
    if (maxEntry > budget) throw new IllegalArgumentException("cache.maxEntry must not be larger than cache.budget");
    return new PluginSettings(enabled, host, port, cert, key, List.copyOf(projects),
        (int) number(p, "engine.slots", 4, 1, 256), text(p, "engine.memory", "512MB"), text(p, "engine.temp", "8GB"),
        (int) number(p, "engine.threads", 4, 1, 256),
        Duration.ofSeconds(number(p, "engine.timeoutSeconds", 300, 0, 86_400)),
        Duration.ofSeconds(number(p, "catalog.refreshSeconds", 60, 5, 86_400)),
        trayUrl, token.isEmpty() ? null : token, repository.isEmpty() ? null : repository,
        number(p, "scan.maxRows", 1_000_000, 1, 10_000_000), number(p, "scan.maxBytes", 1L << 30, 1, 1L << 40),
        (int) number(p, "scan.maxSeconds", 600, 1, 86_400),
        Duration.ofSeconds(number(p, "scan.startTimeoutSeconds", 60, 1, 3_600)), source,
        (int) number(p, "engine.maxPerUser", 4, 0, 256), (int) number(p, "engine.maxPerService", 8, 0, 256),
        Duration.ofSeconds(number(p, "engine.queueSeconds", 30, 0, 3_600)),
        Duration.ofSeconds(number(p, "flight.idleStreamSeconds", 300, 0, 86_400)),
        (int) number(p, "history.days", 30, 1, 366), bool(p, "cache.enabled", true), budget, maxEntry,
        Duration.ofSeconds(number(p, "cache.ttlSeconds", 600, 0, 30L * 86_400)),
        Duration.ofSeconds(number(p, "cache.maxTtlSeconds", 86_400, 0, 30L * 86_400)));
  }

  /** A size as people write it: 2GB, 512MB, 1536KB, or bytes. */
  static String bytes(long n) {
    for (String[] u : new String[][] {{"TB", "40"}, {"GB", "30"}, {"MB", "20"}, {"KB", "10"}}) {
      long unit = 1L << Integer.parseInt(u[1]);
      if (n >= unit && n % unit == 0) return n / unit + u[0];
    }
    return n + "B";
  }

  /** A size such as {@code 2GB}, {@code 512MB} or a number of bytes. */
  static long size(Properties p, String key, long dflt, long min, long max) {
    String v = text(p, key, String.valueOf(dflt)).toUpperCase(Locale.ROOT).replace(" ", "");
    long unit = 1;
    for (String[] u : new String[][] {{"TB", "1099511627776"}, {"GB", "1073741824"}, {"MB", "1048576"},
        {"KB", "1024"}, {"B", "1"}}) {
      if (v.endsWith(u[0])) {
        unit = Long.parseLong(u[1]);
        v = v.substring(0, v.length() - u[0].length());
        break;
      }
    }
    long n;
    try {
      n = Math.multiplyExact(Long.parseLong(v), unit);
    } catch (NumberFormatException | ArithmeticException e) {
      throw new IllegalArgumentException(key + " must be a size such as 2GB or 512MB");
    }
    if (n < min || n > max) throw new IllegalArgumentException(key + " must be between " + min + " and " + max
        + " bytes");
    return n;
  }

  private static String text(Properties p, String key, String dflt) {
    String v = p.getProperty(key);
    return v == null || v.isBlank() ? dflt : v.trim();
  }

  private static boolean bool(Properties p, String key, boolean dflt) {
    String v = text(p, key, String.valueOf(dflt));
    if (v.equalsIgnoreCase("true")) return true;
    if (v.equalsIgnoreCase("false")) return false;
    throw new IllegalArgumentException(key + " must be true or false");
  }

  private static long number(Properties p, String key, long dflt, long min, long max) {
    String v = text(p, key, String.valueOf(dflt));
    long n;
    try {
      n = Long.parseLong(v);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(key + " must be a whole number");
    }
    if (n < min || n > max) throw new IllegalArgumentException(key + " must be between " + min + " and " + max);
    return n;
  }

  private static Path path(Properties p, String key, Path folder) {
    String v = text(p, key, "");
    if (v.isEmpty()) return null;
    Path given = Path.of(v);
    return given.isAbsolute() ? given : folder.resolve(given).normalize();
  }
}
