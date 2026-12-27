package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.catalog.DefinitionStore;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * Definition files ({@code .hds}) in the Helix repository. Every call runs as the system user: the catalog indexes
 * every published service, and who may query which one is decided per caller ({@link PlatformAccess}). Files under
 * {@code /etc} are never definitions.
 */
final class RepositoryDefinitionStore implements DefinitionStore {

  /** The few repository operations the store needs (the plugin's adapter over the server's repository). */
  interface Repository {
    /** Every {@code .hds} file: path and stamp (version id, or modification time when versioning is off). */
    List<Listed> definitionFiles();

    /** A file's stamp and bytes, or empty when it doesn't exist. */
    Optional<Stored> read(String path);

    /** Creates or replaces a file in an existing folder; returns the new stamp. */
    String write(String path, byte[] content);

    void delete(String path);
  }

  private final Repository repository;
  private final HelixServer server;

  RepositoryDefinitionStore(Repository repository, HelixServer server) {
    this.repository = repository;
    this.server = server;
  }

  @Override
  public List<Listed> list() {
    List<Listed> out = new ArrayList<>();
    for (Listed l : system(repository::definitionFiles)) {
      if (isDefinition(l.path())) out.add(l);
    }
    return out;
  }

  @Override
  public Optional<Stored> read(String path) {
    if (!isDefinition(path)) return Optional.empty();
    return system(() -> repository.read(path));
  }

  @Override
  public String write(String path, byte[] content) {
    if (!isDefinition(path)) throw new IllegalArgumentException("not a definition file path: " + path);
    return system(() -> repository.write(path, content));
  }

  @Override
  public void delete(String path) {
    if (!isDefinition(path)) throw new IllegalArgumentException("not a definition file path: " + path);
    system(() -> {
      repository.delete(path);
      return null;
    });
  }

  static boolean isDefinition(String path) {
    return path != null && path.startsWith("/") && !path.startsWith("/etc/") && !path.contains("/../")
        && path.toLowerCase(Locale.ROOT).endsWith(EXTENSION);
  }

  private <T> T system(java.util.concurrent.Callable<T> work) {
    try {
      return server.asSystem(work);
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException("repository call failed: " + e.getMessage(), e);
    }
  }
}
