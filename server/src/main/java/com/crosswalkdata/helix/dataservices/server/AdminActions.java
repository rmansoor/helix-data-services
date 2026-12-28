package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.engine.ResultCache;

import com.crosswalkdata.helix.dataservices.catalog.DefinitionStore;
import com.crosswalkdata.helix.dataservices.catalog.Publisher;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import com.crosswalkdata.helix.dataservices.engine.RunningQuery;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/** What an administrator does from the page (CWDI-501), each change audited with their name. */
final class AdminActions implements Administration {

  /** The engine's running queries, as the page needs them. */
  interface Queries {
    List<RunningQuery.Live> live();

    Optional<RunningQuery.Live> cancel(long id);

    int queued();
  }

  static final String CANCEL = "data-service-cancel";
  static final String CACHE_CLEAR = "data-service-cache-clear";

  private final ServiceCatalog catalog;
  private final DefinitionStore store;
  private final Queries queries;
  private final Supplier<QueryHistory> history;
  private final HelixServer server;
  private final Runnable afterChange;
  private final ResultCache cache;

  AdminActions(ServiceCatalog catalog, DefinitionStore store, Queries queries, Supplier<QueryHistory> history,
               HelixServer server, Runnable afterChange) {
    this(catalog, store, queries, history, server, afterChange, null);
  }

  AdminActions(ServiceCatalog catalog, DefinitionStore store, Queries queries, Supplier<QueryHistory> history,
               HelixServer server, Runnable afterChange, ResultCache cache) {
    this.cache = cache;
    this.catalog = catalog;
    this.store = store;
    this.queries = queries;
    this.history = history;
    this.server = server;
    this.afterChange = afterChange;
  }

  @Override
  public List<ServiceCatalog.Entry> services() {
    return catalog.list(null, null, e -> true);
  }

  @Override
  public List<String> problems() {
    return catalog.problems();
  }

  @Override
  public void unpublish(String project, String name, String user) {
    Publisher publisher = new Publisher(store, catalog, Clock.systemUTC());
    PublishAudit.as(user, () -> publisher.unpublish(project, name));
    afterChange.run();
  }

  @Override
  public List<RunningQuery.Live> running() {
    return queries.live();
  }

  @Override
  public int queued() {
    return queries.queued();
  }

  @Override
  public Optional<RunningQuery.Live> cancel(long queryId, String user) {
    Optional<RunningQuery.Live> was = queries.cancel(queryId);
    was.ifPresent(q -> server.audit(CANCEL, HelixServer.AuditOutcome.OK, user, String.join(", ", q.services()),
        "cancelled query " + q.id() + " of " + q.user()));
    return was;
  }

  @Override
  public QueryHistory history() {
    return history.get();
  }

  @Override
  public ResultCache cache() {
    return cache;
  }

  @Override
  public Optional<ResultCache.Cleared> clearCache(String project, String name, String user) {
    return clear(cache, server, project, name, user);
  }

  /** Clears and audits: actor, the service (or all services) and what went. Shared with the owner's clear. */
  static Optional<ResultCache.Cleared> clear(ResultCache cache, HelixServer server, String project, String name,
                                             String user) {
    if (cache == null) return Optional.empty();
    String service = project == null || name == null ? null : project + "." + name;
    ResultCache.Cleared c = cache.clear(service);
    server.audit(CACHE_CLEAR, HelixServer.AuditOutcome.OK, user, service == null ? "all services" : service,
        "cleared the result cache: " + c.entries() + (c.entries() == 1 ? " entry, " : " entries, ") + c.bytes()
            + " bytes");
    return Optional.of(c);
  }
}
