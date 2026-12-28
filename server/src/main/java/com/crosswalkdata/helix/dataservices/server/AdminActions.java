package com.crosswalkdata.helix.dataservices.server;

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

  private final ServiceCatalog catalog;
  private final DefinitionStore store;
  private final Queries queries;
  private final Supplier<QueryHistory> history;
  private final HelixServer server;
  private final Runnable afterChange;

  AdminActions(ServiceCatalog catalog, DefinitionStore store, Queries queries, Supplier<QueryHistory> history,
               HelixServer server, Runnable afterChange) {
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
}
