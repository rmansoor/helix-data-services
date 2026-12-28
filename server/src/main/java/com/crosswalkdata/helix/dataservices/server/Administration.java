package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.engine.QueryHistory;
import com.crosswalkdata.helix.dataservices.engine.RunningQuery;
import java.util.List;
import java.util.Optional;

/** What the administrators' page works with (CWDI-501): the running plugin, or a stand-in in tests. */
interface Administration {

  /** Every published service, whoever may query it. */
  List<ServiceCatalog.Entry> services();

  /** Definition files the catalog could not take, and why. */
  List<String> problems();

  /** Unpublishes for {@code user}: the definition file is deleted, the pipeline is not touched. */
  void unpublish(String project, String name, String user);

  /** The queries running now, without values. */
  List<RunningQuery.Live> running();

  /** Queries waiting for a slot. */
  int queued();

  /** Cancels a query for {@code user}, with an audit line; empty when it isn't running. */
  Optional<RunningQuery.Live> cancel(long queryId, String user);

  QueryHistory history();

  /** The result cache, or null when it is off (CWDI-497). */
  default com.crosswalkdata.helix.dataservices.engine.ResultCache cache() {
    return null;
  }

  /**
   * Clears the result cache of one service, or all of it when {@code project} and {@code name} are null, for
   * {@code user}, with an audit line. Empty when the cache is off.
   */
  default Optional<com.crosswalkdata.helix.dataservices.engine.ResultCache.Cleared> clearCache(String project,
                                                                                            String name,
                                                                                            String user) {
    return Optional.empty();
  }
}
