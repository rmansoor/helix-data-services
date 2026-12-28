package com.crosswalkdata.helix.dataservices.server;

import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.Callable;

/**
 * What the plugin needs from the Helix server it runs in. {@link PentahoHelixServer} is the real one; tests give their
 * own, so nothing else in the plugin needs a running server.
 */
interface HelixServer {

  /** The plugin's own folder, {@code pentaho-solutions/system/helix-data-services}. */
  Path pluginFolder();

  /** Runs as the server's system user (catalog reads, repository polling). */
  <T> T asSystem(Callable<T> work) throws Exception;

  /** Runs as a user, with that user's roles, as if they were signed in (permission and ACL checks). */
  <T> T asUser(String user, Callable<T> work) throws Exception;

  /** The signed-in user of the current call; null when there is none. */
  String currentUser();

  /** Whether the current user (see {@link #asUser}) holds a permission. A permission nobody declares is never held. */
  boolean isAllowed(String permission);

  /** Whether the current user may read a repository file. */
  boolean canRead(String path);

  /** The repository the definition files live in. */
  RepositoryDefinitionStore.Repository repository();

  /** Turns a stored {@code ENC:} value into the secret; other values are returned as they are. */
  String decrypt(String value);

  /** Checks a user name and password (or API token) with the server's own sign-in rules. */
  Optional<SignedIn> signIn(String user, String password, String address);

  /** The user an API token ({@code hlx_...}) belongs to, if it is one of this server's; the token is not checked. */
  Optional<String> tokenOwner(String token);

  /**
   * Records one line in the server's audit trail ({@code IAuditLog}, CWDI-498). Never throws and never waits: an audit
   * that can't be written is dropped with a warning.
   *
   * @param type    a short lower-case word with dashes, such as {@code data-service-query}
   * @param outcome {@link AuditOutcome}
   * @param actor   the user it was done by or for
   * @param target  what it was done to (service names and versions, a definition path)
   * @param detail  what happened; never values, secrets or SQL text
   */
  void audit(String type, AuditOutcome outcome, String actor, String target, String detail);

  /** What came of an audited action. */
  enum AuditOutcome { OK, REFUSED, FAILED }

  /**
   * A user the server's sign-in rules accepted.
   *
   * @param user   the user name as the server knows it
   * @param scoped whether the sign-in used a token limited to some uses (refused here: no scope covers queries)
   */
  record SignedIn(String user, boolean scoped) {}

  /** A pipeline file at its saved version, as the current user reads it (CWDI-500). */
  record PipelineFile(String path, String version, byte[] content) {}

  /** The pipeline file at its latest saved version; empty when it doesn't exist or the current user may not read it. */
  Optional<PipelineFile> pipelineFile(String path) throws java.io.IOException;

  /** Whether the current user may change the file (Studio Pipelines' authors: the draft test needs it). */
  boolean mayWrite(String path);
}
