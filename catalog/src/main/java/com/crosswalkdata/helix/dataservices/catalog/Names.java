package com.crosswalkdata.helix.dataservices.catalog;

import java.util.Locale;
import java.util.regex.Pattern;

/** Name rules for projects, services, columns and parameters. Names compare case-insensitively, like SQL. */
public final class Names {
  private Names() {}

  private static final Pattern NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,127}");

  public static void check(String what, String name) {
    if (name == null || !NAME.matcher(name).matches()) {
      throw new PublishException("HDS-NAME", what + " name '" + name
          + "' must start with a letter or _ and use only letters, digits and _ (at most 128)");
    }
  }

  /** The key a name is unique under: SQL compares unquoted names without case. */
  public static String key(String name) {
    return name.toLowerCase(Locale.ROOT);
  }
}
