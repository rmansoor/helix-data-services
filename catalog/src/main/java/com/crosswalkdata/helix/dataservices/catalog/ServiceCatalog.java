package com.crosswalkdata.helix.dataservices.catalog;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/**
 * The in-memory index of published services (design section 4, "Catalog"). It is built at start-up from the
 * definition files (or a snapshot, then reconciled) and kept current by repository change events. Every metadata call
 * is answered from memory; the catalog has no way to load a pipeline.
 *
 * <p>Thread safety: reads use an immutable snapshot of the index; changes are serialised and swap the snapshot.
 */
public final class ServiceCatalog {

  /** One published service: where its file is, the file's stamp, and the definition. */
  public record Entry(String path, String stamp, ServiceDefinition definition) {}

  /** What changed in the catalog: a service appeared, changed or went away (CWDI-498 audits these). */
  public enum Change { PUBLISHED, REPUBLISHED, UNPUBLISHED }

  /** Told of each service that changed, after the index is swapped. Must not throw. */
  public interface ChangeListener {
    void changed(Change change, Entry entry);
  }

  private volatile ChangeListener listener;

  /** Sets who is told of changes; null for nobody. The listener is not told of what {@code build} reads. */
  public void onChange(ChangeListener l) {
    this.listener = l;
  }

  private record Index(Map<String, Map<String, Entry>> byProject, Map<String, Entry> byPath) {
    static final Index EMPTY = new Index(Map.of(), Map.of());
  }

  private final DefinitionStore store;
  private final ProjectList projects;
  private volatile Index index = Index.EMPTY;
  private final AtomicLong version = new AtomicLong();
  private final AtomicLong fileReads = new AtomicLong();
  private final Set<String> problems = java.util.Collections.synchronizedSet(new java.util.LinkedHashSet<>());

  public ServiceCatalog(DefinitionStore store, ProjectList projects) {
    this.store = store;
    this.projects = projects;
  }

  /** Changes on every publish, unpublish, move or ACL change; part of the plan cache key. */
  public long version() {
    return version.get();
  }

  /** Definition files read so far (start-up and events); metadata calls never add to it. */
  public long fileReads() {
    return fileReads.get();
  }

  /** Files that could not be indexed, with the reason. Never fatal. */
  public List<String> problems() {
    synchronized (problems) {
      return List.copyOf(problems);
    }
  }

  public ProjectList projects() {
    return projects;
  }

  // ------------------------------------------------------------------ build

  /** Builds the index from every definition file. */
  public synchronized void build() {
    problems.clear();
    Map<String, Entry> byPath = new HashMap<>();
    for (DefinitionStore.Listed l : store.list()) {
      readEntry(l.path()).ifPresent(e -> byPath.put(e.path(), e));
    }
    swap(byPath);
  }

  /**
   * Builds from a snapshot, then reconciles with the store: only files whose stamp changed are read again, removed
   * files are dropped. A missing or unreadable snapshot means a full build.
   */
  public synchronized void build(Path snapshot) {
    problems.clear();
    Map<String, Entry> old = new HashMap<>();
    if (snapshot != null && Files.isRegularFile(snapshot)) {
      try {
        List<Entry> entries = DefinitionJson.MAPPER.readValue(snapshot.toFile(), new TypeReference<List<Entry>>() {});
        entries.forEach(e -> old.put(e.path(), e));
      } catch (IOException e) {
        problems.add("snapshot " + snapshot + " ignored: " + e.getMessage());
      }
    }
    Map<String, Entry> byPath = new HashMap<>();
    for (DefinitionStore.Listed l : store.list()) {
      Entry e = old.get(l.path());
      if (e != null && e.stamp().equals(l.stamp())) byPath.put(l.path(), e);
      else readEntry(l.path()).ifPresent(x -> byPath.put(x.path(), x));
    }
    swap(byPath);
  }

  /**
   * Reconciles with the store without a snapshot: reads only files that are new or whose stamp changed, drops removed
   * ones, and keeps the index (and its version, so cached plans stay valid) when nothing changed. For stores that
   * send no change events, such as the Helix repository, which the server plugin polls.
   *
   * @return whether anything changed
   */
  public synchronized boolean refresh() {
    Map<String, Entry> current = pathsCopy();
    List<DefinitionStore.Listed> listed = store.list();
    boolean same = listed.size() == current.size();
    if (same) {
      for (DefinitionStore.Listed l : listed) {
        Entry e = current.get(l.path());
        if (e == null || !e.stamp().equals(l.stamp())) {
          same = false;
          break;
        }
      }
    }
    if (same) return false;
    problems.clear();
    Map<String, Entry> byPath = new HashMap<>();
    for (DefinitionStore.Listed l : listed) {
      Entry e = current.get(l.path());
      if (e != null && e.stamp().equals(l.stamp())) byPath.put(l.path(), e);
      else readEntry(l.path()).ifPresent(x -> byPath.put(x.path(), x));
    }
    swap(byPath);
    return true;
  }

  public void writeSnapshot(Path snapshot) {
    try {
      Files.createDirectories(snapshot.toAbsolutePath().getParent());
      Path tmp = Files.createTempFile(snapshot.toAbsolutePath().getParent(), "catalog", ".tmp");
      DefinitionJson.MAPPER.writeValue(tmp.toFile(), new ArrayList<>(index.byPath().values()));
      Files.move(tmp, snapshot, java.nio.file.StandardCopyOption.REPLACE_EXISTING,
          java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private Optional<Entry> readEntry(String path) {
    Optional<DefinitionStore.Stored> s = store.read(path);
    if (s.isEmpty()) return Optional.empty();
    fileReads.incrementAndGet();
    try {
      ServiceDefinition d = DefinitionJson.read(s.get().content());
      return Optional.of(new Entry(path, s.get().stamp(), d));
    } catch (RuntimeException e) {
      problems.add(path + ": " + e.getMessage());
      return Optional.empty();
    }
  }

  /** Rebuilds the per-project maps. Two files claiming one project.name: the first path (sorted) wins. */
  private void swap(Map<String, Entry> byPath) {
    Map<String, Map<String, Entry>> byProject = new HashMap<>();
    Map<String, Entry> kept = new HashMap<>();
    List<Entry> sorted = new ArrayList<>(byPath.values());
    sorted.sort(Comparator.comparing(Entry::path));
    for (Entry e : sorted) {
      ServiceDefinition d = e.definition();
      String project = projects.find(d.project());
      if (project == null) {
        problems.add(e.path() + ": project " + d.project() + " is not in the project list; service not offered");
        continue;
      }
      Map<String, Entry> services = byProject.computeIfAbsent(Names.key(project), k -> new HashMap<>());
      Entry clash = services.putIfAbsent(Names.key(d.name()), e);
      if (clash != null) {
        problems.add(e.path() + ": " + d.qualifiedName() + " is already published by " + clash.path());
        continue;
      }
      kept.put(e.path(), e);
    }
    byProject.replaceAll((k, v) -> Map.copyOf(v));
    Map<String, Entry> before = index.byPath();
    index = new Index(Map.copyOf(byProject), Map.copyOf(kept));
    version.incrementAndGet();
    tell(before, kept);
  }

  private void tell(Map<String, Entry> before, Map<String, Entry> after) {
    ChangeListener l = listener;
    if (l == null) return;
    try {
      for (Entry e : after.values()) {
        Entry old = before.get(e.path());
        if (old == null) l.changed(Change.PUBLISHED, e);
        else if (!old.stamp().equals(e.stamp())) l.changed(Change.REPUBLISHED, e);
      }
      for (Entry e : before.values()) if (!after.containsKey(e.path())) l.changed(Change.UNPUBLISHED, e);
    } catch (RuntimeException ignored) {
      // a listener never breaks the catalog
    }
  }

  private Map<String, Entry> pathsCopy() {
    return new HashMap<>(index.byPath());
  }

  // ------------------------------------------------------------------ repository events

  /** A definition file was created or changed. */
  public synchronized void onSaved(String path) {
    if (!path.endsWith(DefinitionStore.EXTENSION)) return;
    Map<String, Entry> m = pathsCopy();
    m.remove(path);
    readEntry(path).ifPresent(e -> m.put(path, e));
    swap(m);
  }

  public synchronized void onDeleted(String path) {
    if (!index.byPath().containsKey(path)) return;
    Map<String, Entry> m = pathsCopy();
    m.remove(path);
    swap(m);
  }

  public synchronized void onMoved(String from, String to) {
    Map<String, Entry> m = pathsCopy();
    m.remove(from);
    if (to.endsWith(DefinitionStore.EXTENSION)) readEntry(to).ifPresent(e -> m.put(to, e));
    swap(m);
  }

  /** Permissions changed: who may see which service changes, so cached plans and listings must be refreshed. */
  public void onAclChanged(String path) {
    version.incrementAndGet();
  }

  /** The pipeline file was deleted: every service on it is unpublished (its definition file deleted). */
  public synchronized List<String> onPipelineDeleted(String pipelinePath) {
    return unpublishWhere(e -> e.definition().pipeline().path().equals(pipelinePath));
  }

  /** The pipeline was saved with these steps: services whose step is gone are unpublished. */
  public synchronized List<String> onPipelineSaved(String pipelinePath, Set<String> stepNames) {
    return unpublishWhere(e -> e.definition().pipeline().path().equals(pipelinePath)
        && !stepNames.contains(e.definition().step()));
  }

  private List<String> unpublishWhere(Predicate<Entry> which) {
    List<String> gone = new ArrayList<>();
    Map<String, Entry> m = pathsCopy();
    for (Entry e : List.copyOf(m.values())) {
      if (which.test(e)) {
        store.delete(e.path());
        m.remove(e.path());
        gone.add(e.definition().qualifiedName());
      }
    }
    if (!gone.isEmpty()) swap(m);
    return gone;
  }

  // ------------------------------------------------------------------ metadata (memory only)

  public Optional<Entry> get(String project, String name) {
    if (project == null || name == null) return Optional.empty();
    Map<String, Entry> services = index.byProject().get(Names.key(project));
    return services == null ? Optional.empty() : Optional.ofNullable(services.get(Names.key(name)));
  }

  /**
   * Services in a project (null: all projects) whose name matches a SQL LIKE pattern (null: all), that the caller may
   * see, sorted by project and name.
   */
  public List<Entry> list(String project, String namePattern, Predicate<Entry> visible) {
    Pattern p = namePattern == null ? null : like(namePattern);
    List<Entry> out = new ArrayList<>();
    index.byProject().forEach((proj, services) -> {
      if (project != null && !proj.equals(Names.key(project))) return;
      for (Entry e : services.values()) {
        if ((p == null || p.matcher(e.definition().name()).matches()) && visible.test(e)) out.add(e);
      }
    });
    out.sort(Comparator.comparing((Entry e) -> Names.key(e.definition().project()))
        .thenComparing(e -> Names.key(e.definition().name())));
    return out;
  }

  /** SQL LIKE (% and _, backslash escapes) to a case-insensitive regex. */
  public static Pattern like(String pattern) {
    StringBuilder b = new StringBuilder();
    for (int i = 0; i < pattern.length(); i++) {
      char c = pattern.charAt(i);
      if (c == '\\' && i + 1 < pattern.length()) b.append(Pattern.quote(String.valueOf(pattern.charAt(++i))));
      else if (c == '%') b.append(".*");
      else if (c == '_') b.append('.');
      else b.append(Pattern.quote(String.valueOf(c)));
    }
    return Pattern.compile(b.toString(), Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
  }
}
