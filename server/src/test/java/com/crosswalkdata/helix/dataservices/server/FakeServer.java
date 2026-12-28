package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.catalog.DefinitionStore;
import com.crosswalkdata.helix.dataservices.catalog.FileSystemDefinitionStore;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

/** A Helix server in memory: users with permissions, readable paths, passwords and tokens. */
final class FakeServer implements HelixServer {

  static final String SYSTEM = "<system>";

  final Path folder;
  final FileSystemDefinitionStore files;
  final Map<String, Set<String>> permissions = new HashMap<>();
  final Map<String, Set<String>> readable = new HashMap<>();
  final Map<String, String> passwords = new HashMap<>();
  final Map<String, String> tokens = new HashMap<>();
  final Set<String> scopedTokens = new java.util.HashSet<>();
  final AtomicInteger asSystemCalls = new AtomicInteger();
  final AtomicInteger asUserCalls = new AtomicInteger();
  volatile boolean failChecks;
  private final ThreadLocal<String> current = new ThreadLocal<>();

  FakeServer(Path folder, Path repository) {
    this.folder = folder;
    this.files = new FileSystemDefinitionStore(repository);
  }

  /** Pipeline files by path, and who may change them. */
  final Map<String, PipelineFile> pipelines = new HashMap<>();
  final Map<String, Set<String>> writable = new HashMap<>();
  /** Thrown by pipelineFile: a repository that fails (as on a server, CWDI-500 live check). */
  RuntimeException failReading;

  @Override
  public java.util.Optional<PipelineFile> pipelineFile(String path) {
    if (failReading != null) throw failReading;
    PipelineFile f = pipelines.get(path);
    String user = current.get();
    if (f == null || user == null) return java.util.Optional.empty();
    boolean may = readable.getOrDefault(user, Set.of()).contains(path)
        || writable.getOrDefault(user, Set.of()).contains(path);
    return may ? java.util.Optional.of(f) : java.util.Optional.empty();
  }

  @Override
  public boolean mayWrite(String path) {
    String user = current.get();
    return user != null && writable.getOrDefault(user, Set.of()).contains(path);
  }

  @Override
  public String currentUser() {
    return current.get();
  }

  /** Every audit line, as "type outcome actor | target | detail". */
  final java.util.List<String> audits = new java.util.concurrent.CopyOnWriteArrayList<>();

  @Override
  public void audit(String type, AuditOutcome outcome, String actor, String target, String detail) {
    audits.add(type + " " + outcome + " " + actor + " | " + target + " | " + detail);
  }

  @Override
  public Path pluginFolder() {
    return folder;
  }

  @Override
  public <T> T asSystem(Callable<T> work) throws Exception {
    asSystemCalls.incrementAndGet();
    return as(SYSTEM, work);
  }

  @Override
  public <T> T asUser(String user, Callable<T> work) throws Exception {
    asUserCalls.incrementAndGet();
    if (failChecks) throw new IllegalStateException("the repository is down");
    return as(user, work);
  }

  private <T> T as(String user, Callable<T> work) throws Exception {
    String before = current.get();
    current.set(user);
    try {
      return work.call();
    } finally {
      current.set(before);
    }
  }

  @Override
  public boolean isAllowed(String permission) {
    return permissions.getOrDefault(current.get(), Set.of()).contains(permission);
  }

  @Override
  public boolean canRead(String path) {
    return readable.getOrDefault(current.get(), Set.of()).contains(path);
  }

  @Override
  public RepositoryDefinitionStore.Repository repository() {
    return new RepositoryDefinitionStore.Repository() {
      @Override
      public List<DefinitionStore.Listed> definitionFiles() {
        check();
        return files.list();
      }

      @Override
      public Optional<DefinitionStore.Stored> read(String path) {
        check();
        return files.read(path);
      }

      @Override
      public String write(String path, byte[] content) {
        check();
        return files.write(path, content);
      }

      @Override
      public void delete(String path) {
        check();
        files.delete(path);
      }

      private void check() {
        if (!SYSTEM.equals(current.get())) throw new IllegalStateException("repository call not as the system user");
      }
    };
  }

  @Override
  public String decrypt(String value) {
    return value.startsWith("ENC:") ? new String(java.util.Base64.getDecoder().decode(value.substring(4)),
        StandardCharsets.UTF_8) : value;
  }

  @Override
  public Optional<SignedIn> signIn(String user, String password, String address) {
    if (password.equals(tokens.get(user))) return Optional.of(new SignedIn(user, scopedTokens.contains(password)));
    return password.equals(passwords.get(user)) ? Optional.of(new SignedIn(user, false)) : Optional.empty();
  }

  @Override
  public Optional<String> tokenOwner(String token) {
    return tokens.entrySet().stream().filter(e -> e.getValue().equals(token)).map(Map.Entry::getKey).findFirst();
  }
}
