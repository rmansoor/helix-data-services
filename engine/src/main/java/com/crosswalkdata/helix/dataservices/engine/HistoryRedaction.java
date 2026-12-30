package com.crosswalkdata.helix.dataservices.engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Takes the query's values out of what the query history keeps (CWDI-499): a query such as
 * {@code WHERE ssn = '123-45-6789'} must leave no value behind, only its shape. Literals become {@code ?}; names,
 * column references ({@code $3}), types ({@code DECIMAL(10, 2)}) and group sets ({@code {0, 1}}) stay.
 */
public final class HistoryRedaction {
  private static final ObjectMapper JSON = new ObjectMapper();
  /** Types whose size or precision is written in parentheses: those numbers are not values. */
  private static final Set<String> SIZED_TYPES = Set.of("CHAR", "VARCHAR", "CHARACTER", "DECIMAL", "NUMERIC", "DEC",
      "BINARY", "VARBINARY", "TIME", "TIMESTAMP", "TIMESTAMP_WITH_LOCAL_TIME_ZONE", "FLOAT", "DOUBLE", "INTERVAL");

  private HistoryRedaction() {}

  /** SQL or a Calcite plan, with every string, number, date and time literal shown as {@code ?}. */
  public static String sql(String s) {
    if (s == null) return null;
    StringBuilder b = new StringBuilder(s.length());
    int n = s.length();
    int i = 0;
    while (i < n) {
      char c = s.charAt(i);
      if (c == '\'') {
        i = skipQuoted(s, i, '\'');
        b.append("'?'");
      } else if (c == '"') {
        int end = skipQuoted(s, i, '"');
        b.append(s, i, end); // a quoted name
        i = end;
      } else if (isNameStart(c)) {
        int end = i;
        while (end < n && isNamePart(s.charAt(end))) end++;
        String word = s.substring(i, end);
        b.append(word);
        i = end;
        if (i < n && s.charAt(i) == '(' && SIZED_TYPES.contains(word.toUpperCase(Locale.ROOT))) {
          int close = s.indexOf(')', i);
          if (close > 0 && s.substring(i + 1, close).matches("[\\d,\\s]*")) {
            b.append(s, i, close + 1);
            i = close + 1;
          }
        }
      } else if (c == '{') {
        int close = s.indexOf('}', i);
        if (close > 0 && s.substring(i + 1, close).matches("[\\d,\\s]*")) { // a group set
          b.append(s, i, close + 1);
          i = close + 1;
        } else {
          b.append(c);
          i++;
        }
      } else if (Character.isDigit(c)) {
        int end = number(s, i);
        if (end < n && isNameStart(s.charAt(end))) { // part of a name, like 16LE in _UTF-16LE
          while (end < n && isNamePart(s.charAt(end))) end++;
          b.append(s, i, end);
        } else {
          b.append('?');
        }
        i = end;
      } else {
        b.append(c);
        i++;
      }
    }
    return b.toString();
  }

  /**
   * {@code sha256:} and the hex SHA-256 of the SQL text as the client sent it: the same query is found again by its
   * hash, while the text, which may hold values, is not kept (CWDI-498).
   */
  public static String sqlHash(String sql) {
    if (sql == null) return null;
    try {
      byte[] d = java.security.MessageDigest.getInstance("SHA-256").digest(sql.getBytes(java.nio.charset.StandardCharsets.UTF_8));
      return "sha256:" + java.util.HexFormat.of().formatHex(d);
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** An error message with its quoted values shown as {@code '?'}; its counts and limits stay. */
  public static String message(String s) {
    if (s == null) return null;
    StringBuilder b = new StringBuilder(s.length());
    int i = 0;
    while (i < s.length()) {
      int word = contraction(s, i);
      if (word > 0) { // CWDI-621: the apostrophe of "don't" or "worker's" is text, not a quoted value
        b.append(s, i, i + word);
        i += word;
      } else if (s.charAt(i) == '\'') {
        i = skipQuoted(s, i, '\'');
        b.append("'?'");
      } else {
        b.append(s.charAt(i++));
      }
    }
    return b.toString();
  }

  /**
   * The length of an English contraction ending that starts with the apostrophe at {@code i} ({@code 't} of
   * "couldn't", {@code 's} of "worker's", {@code 're}, {@code 've}, {@code 'll}, {@code 'd}, {@code 'm}), or 0. It must
   * follow a letter and end the word; anything else is a quote, so a value is never shown.
   */
  static int contraction(String s, int i) {
    if (s.charAt(i) != '\'' || i == 0 || !Character.isLetter(s.charAt(i - 1))) return 0;
    for (String end : CONTRACTIONS) {
      int after = i + 1 + end.length();
      if (s.regionMatches(true, i + 1, end, 0, end.length())
          && (after == s.length() || !Character.isLetterOrDigit(s.charAt(after)))) {
        return 1 + end.length();
      }
    }
    return 0;
  }

  private static final List<String> CONTRACTIONS = List.of("re", "ve", "ll", "t", "s", "d", "m");

  /** The push-down Tray echoes back (JSON): each filter's values become {@code "?"}; null when it isn't JSON. */
  public static String pushDown(String json) {
    if (json == null) return null;
    try {
      JsonNode root = JSON.readTree(json);
      hideValues(root);
      return JSON.writeValueAsString(root);
    } catch (Exception e) {
      return null;
    }
  }

  private static void hideValues(JsonNode node) {
    if (node instanceof ObjectNode o) {
      for (Map.Entry<String, JsonNode> e : o.properties()) {
        if (e.getKey().equals("values") && e.getValue() instanceof ArrayNode a) {
          for (int k = 0; k < a.size(); k++) a.set(k, a.get(k).isContainerNode() ? a.get(k) : a.textNode("?"));
          for (JsonNode child : a) hideValues(child);
        } else {
          hideValues(e.getValue());
        }
      }
    } else if (node instanceof ArrayNode a) {
      for (JsonNode child : a) hideValues(child);
    }
  }

  private static int skipQuoted(String s, int start, char q) {
    int j = start + 1;
    while (j < s.length()) {
      if (s.charAt(j) == q) {
        if (j + 1 < s.length() && s.charAt(j + 1) == q) {
          j += 2;
          continue;
        }
        return j + 1;
      }
      j++;
    }
    return s.length();
  }

  /** A number, or a date or time written with digits: 42, 1.5, 2E10, 2024-01-31, 10:30:00.123. */
  private static int number(String s, int i) {
    int n = s.length();
    int j = i;
    while (true) {
      while (j < n && Character.isDigit(s.charAt(j))) j++;
      if (j + 1 < n && ".-:".indexOf(s.charAt(j)) >= 0 && Character.isDigit(s.charAt(j + 1))) {
        j++;
        continue;
      }
      if (j + 1 < n && (s.charAt(j) == 'E' || s.charAt(j) == 'e')
          && (Character.isDigit(s.charAt(j + 1)) || (j + 2 < n && "+-".indexOf(s.charAt(j + 1)) >= 0
              && Character.isDigit(s.charAt(j + 2))))) {
        j += 2;
        continue;
      }
      return j;
    }
  }

  private static boolean isNameStart(char c) {
    return Character.isLetter(c) || c == '_' || c == '$' || c == '#';
  }

  private static boolean isNamePart(char c) {
    return isNameStart(c) || Character.isDigit(c);
  }
}
