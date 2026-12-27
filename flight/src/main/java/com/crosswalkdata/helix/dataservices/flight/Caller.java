package com.crosswalkdata.helix.dataservices.flight;

import com.crosswalkdata.helix.dataservices.engine.QueryContext;
import java.util.Objects;

/**
 * A signed-in caller: the Helix user name and what that user may see (the default project and the services visible
 * to their roles).
 *
 * @param user    the Helix user name; prepared statements and running queries belong to it
 * @param context visibility and name resolution for this user's queries and metadata calls
 */
public record Caller(String user, QueryContext context) {
  public Caller {
    Objects.requireNonNull(user, "user");
    Objects.requireNonNull(context, "context");
  }
}
