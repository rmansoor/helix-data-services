package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import java.util.function.Predicate;

/**
 * Who is asking and where unqualified names resolve.
 *
 * @param defaultProject the schema for unqualified service names
 * @param visible        which services the caller may see (permissions, CWDI-498)
 * @param visibilityKey  identifies {@code visible} for the plan cache: callers with the same key see the same services
 *                       (for example the sorted role list)
 */
public record QueryContext(String defaultProject, Predicate<ServiceCatalog.Entry> visible, String visibilityKey) {

  /** Everything visible, default project {@code main}: tests and tools. */
  public static final QueryContext ALL = new QueryContext(ProjectList.DEFAULT, e -> true, "*");
}
