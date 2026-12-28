package com.crosswalkdata.helix.jdbc;

import java.nio.charset.StandardCharsets;
import java.sql.SQLWarning;

/**
 * The server's record on a result's last batch (its Flight app metadata): {@code {"end":true,"queryId":..,"rows":..,
 * ...}} and, for a result cut at a scan's row limit (CWDI-517), {@code "warning":{"code":"WARN-ROW-LIMIT","message":
 * "..."}}. Only the warning is read here; the driver carries no JSON library, and the server writes this record in
 * exactly this shape.
 */
final class EndRecord {

  /** The SQLSTATE of a warning without a more specific class. */
  static final String WARNING_STATE = "01000";

  private EndRecord() {
  }

  /** The warning in an end record, or null: none, or not an end record. */
  static SQLWarning warning(byte[] metadata) {
    if (metadata == null || metadata.length == 0) return null;
    String json = new String(metadata, StandardCharsets.UTF_8);
    if (!json.startsWith("{\"end\":true")) return null;
    int w = json.indexOf("\"warning\":{\"code\":\"");
    if (w < 0) return null;
    int codeStart = w + "\"warning\":{\"code\":\"".length();
    int codeEnd = json.indexOf('"', codeStart);
    if (codeEnd < 0) return null;
    String code = json.substring(codeStart, codeEnd);
    String key = "\"message\":\"";
    int m = json.indexOf(key, codeEnd);
    String message = m < 0 ? "the result has a warning" : string(json, m + key.length());
    return new SQLWarning(code + ": " + message, WARNING_STATE);
  }

  /** A JSON string's text, from just after its opening quote. */
  static String string(String json, int from) {
    StringBuilder b = new StringBuilder();
    for (int i = from; i < json.length(); i++) {
      char c = json.charAt(i);
      if (c == '"') return b.toString();
      if (c != '\\' || i + 1 >= json.length()) {
        b.append(c);
        continue;
      }
      char e = json.charAt(++i);
      switch (e) {
        case 'n' -> b.append('\n');
        case 't' -> b.append('\t');
        case 'r' -> b.append('\r');
        case 'b' -> b.append('\b');
        case 'f' -> b.append('\f');
        case 'u' -> {
          if (i + 4 < json.length()) {
            b.append((char) Integer.parseInt(json.substring(i + 1, i + 5), 16));
            i += 4;
          }
        }
        default -> b.append(e); // \" \\ \/
      }
    }
    return b.toString();
  }
}
