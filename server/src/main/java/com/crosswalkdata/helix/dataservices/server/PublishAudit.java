package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;

/**
 * Audits services appearing, changing and going away (design section 10, CWDI-498), however that happened: published
 * from Studio Pipelines, a definition file uploaded or deleted, or unpublished because its pipeline or step is gone. It
 * is told by the catalog, so it sees every route. The repository's own audit records who changed the file and its
 * sharing; this line says what it meant for data services.
 */
final class PublishAudit implements ServiceCatalog.ChangeListener {

  static final String PUBLISH = "data-service-publish";
  static final String UNPUBLISH = "data-service-unpublish";

  private final HelixServer server;
  /** Who is changing the catalog on this thread, when the plugin itself does it for a user (an admin's unpublish). */
  private static final ThreadLocal<String> ACTOR = new ThreadLocal<>();

  /** Runs a change the plugin makes for {@code user}, so its audit line names them. */
  static void as(String user, Runnable change) {
    String before = ACTOR.get();
    ACTOR.set(user);
    try {
      change.run();
    } finally {
      if (before == null) ACTOR.remove();
      else ACTOR.set(before);
    }
  }

  PublishAudit(HelixServer server) {
    this.server = server;
  }

  @Override
  public void changed(ServiceCatalog.Change change, ServiceCatalog.Entry e) {
    var d = e.definition();
    String target = d.qualifiedName() + "@" + d.pipeline().version();
    String detail = switch (change) {
      case PUBLISHED -> "published from " + d.pipeline().path() + ", step " + d.step() + "; definition " + e.path();
      case REPUBLISHED -> "republished from " + d.pipeline().path() + ", step " + d.step() + "; definition " + e.path();
      case UNPUBLISHED -> "unpublished; definition " + e.path() + " is gone";
    };
    String acting = ACTOR.get();
    String actor = acting != null ? acting
        : change == ServiceCatalog.Change.UNPUBLISHED || d.publishedBy() == null ? "system" : d.publishedBy();
    server.audit(change == ServiceCatalog.Change.UNPUBLISHED ? UNPUBLISH : PUBLISH, HelixServer.AuditOutcome.OK, actor,
        target, detail);
  }
}
