package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import java.util.List;
import java.util.function.Predicate;

/**
 * Who is asking and where unqualified names resolve.
 *
 * @param defaultProject the schema for unqualified service names
 * @param visible        which services the caller may see (permissions, CWDI-498)
 * @param visibilityKey  identifies {@code visible} for the plan cache: callers with the same key see the same services
 *                       (for example the sorted role list)
 */
public record QueryContext(String defaultProject, Predicate<ServiceCatalog.Entry> visible, String visibilityKey,
                           List<ServiceCatalog.Entry> drafts) {

  /**
   * Draft services (CWDI-500): an author's unpublished service, visible to this query only, in place of a published
   * one of the same name. Never from Flight SQL, JDBC or REST queries; only Studio Pipelines' test path sets them.
   */
  public QueryContext {
    drafts = drafts == null ? List.of() : List.copyOf(drafts);
  }

  public QueryContext(String defaultProject, Predicate<ServiceCatalog.Entry> visible, String visibilityKey) {
    this(defaultProject, visible, visibilityKey, List.of());
  }

  /** This context with one draft service added. */
  public QueryContext withDraft(ServiceCatalog.Entry draft) {
    java.util.List<ServiceCatalog.Entry> d = new java.util.ArrayList<>(drafts);
    d.add(draft);
    return new QueryContext(defaultProject, visible, visibilityKey, d);
  }

  /** Whether an entry is a draft rather than a published service. */
  public static boolean isDraft(ServiceCatalog.Entry e) {
    return e.stamp() != null && e.stamp().startsWith(DRAFT_STAMP);
  }

  /** The stamp prefix of draft entries. */
  public static final String DRAFT_STAMP = "draft:";

  /** Everything visible, default project {@code main}: tests and tools. */
  public static final QueryContext ALL = new QueryContext(ProjectList.DEFAULT, e -> true, "*");
}
