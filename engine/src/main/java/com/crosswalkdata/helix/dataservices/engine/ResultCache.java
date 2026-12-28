package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * The result cache (design 5.5, 7; CWDI-497): scans kept as Arrow IPC stream files on local disk, in front of the real
 * sources.
 *
 * <ul>
 *   <li><b>Per user:</b> a scan runs as the querying user (a server run made as them, or a Tray scan on their
 *       behalf), so what it returns can depend on who asks: their access to connections and files, rules, variables
 *       such as the user name. Entries are therefore never shared between users: the user is part of the key, and a
 *       wider entry answers only the same user. (Should services one day run as their publisher, entries of those could
 *       be shared; until then, never.)</li>
 *   <li><b>Key:</b> the user, the service and its catalog stamp (so its published version and definition), the scan request
 *       after push-down (columns, filters, limit) and the parameter values. A source fingerprint joins the key when
 *       sources offer one.</li>
 *   <li><b>Lookup:</b> the same key first, complete or still filling; then a complete entry of the same service, stamp
 *       and parameters whose request is wider (more columns, fewer filters, no limit). The engine re-applies the whole
 *       query, so a wider entry gives the same result. An entry with a limit only answers the same filters with no
 *       bigger limit.</li>
 *   <li><b>Fill:</b> a miss starts one fill, which runs the scan with the cache's own memory and writes its batches to
 *       the file as they come. Every query reads the file, also while it grows: a second identical query during the
 *       fill reads the same file instead of starting another run.</li>
 *   <li><b>Bounds:</b> a total disk budget with least-recently-used eviction by size, and a largest entry: an entry
 *       that grows past it is still written for the queries reading it, then dropped, and never offered again (the
 *       next query reads the source).</li>
 *   <li><b>Never a short result:</b> a failed or cancelled fill fails its readers with an error and leaves no file.
 *       When every reader of a filling entry has gone, the scan is cancelled at its source.</li>
 *   <li><b>Invalidation:</b> a service's change or removal in the catalog ({@link #invalidate}), its TTL (per
 *       service, at most the administrator's maximum), and clears.</li>
 * </ul>
 *
 * <p>Entries don't outlive the server: the folder is emptied at start.
 */
public final class ResultCache implements ServiceSources, AutoCloseable {

  /**
   * @param dir           the cache folder (emptied at start)
   * @param budgetBytes   the most disk all entries may take
   * @param maxEntryBytes the largest entry
   * @param defaultTtl    the TTL of a service that sets none
   * @param maxTtl        the longest TTL any service may have
   */
  public record Settings(Path dir, long budgetBytes, long maxEntryBytes, Duration defaultTtl, Duration maxTtl) {
    public Settings {
      if (budgetBytes <= 0 || maxEntryBytes <= 0) throw new IllegalArgumentException("cache sizes must be positive");
      maxEntryBytes = Math.min(maxEntryBytes, budgetBytes);
    }

    /** 2 GB, the largest entry a quarter of it, TTL 10 minutes, at most a day (design 7). */
    public static Settings defaults(Path dir) {
      return new Settings(dir, 2L << 30, 512L << 20, Duration.ofMinutes(10), Duration.ofDays(1));
    }
  }

  /** How a scan used the cache, as the query history and the audit line say it. */
  public static final String HIT = "hit";
  public static final String SHARED = "shared";
  public static final String MISS = "miss";
  public static final String OFF = "off";

  /** Counters for the console and the usage tab. */
  public record Stats(long hits, long shared, long misses, long bypassed, long oversize, long evictions, long entries,
                      long bytes, long budgetBytes, long maxEntryBytes) {}

  /** One entry, for the console: no values, the request as a shape only. */
  public record EntryInfo(String service, String version, int columns, int filters, Long limit, String state,
                          long bytes, Instant created, Instant expires, int readers) {}

  private final ServiceSources delegate;
  private final Settings settings;
  private final Clock clock;
  private final BufferAllocator allocator;
  private final Map<String, Entry> index = new ConcurrentHashMap<>();
  private final Set<Entry> all = ConcurrentHashMap.newKeySet();
  private final AtomicLong bytes = new AtomicLong();
  private final AtomicLong hits = new AtomicLong();
  private final AtomicLong shared = new AtomicLong();
  private final AtomicLong misses = new AtomicLong();
  private final AtomicLong bypassed = new AtomicLong();
  private final AtomicLong oversize = new AtomicLong();
  private final AtomicLong evictions = new AtomicLong();
  private final AtomicLong names = new AtomicLong();
  private volatile boolean closed;
  private final Set<Thread> fills = ConcurrentHashMap.newKeySet();

  public ResultCache(ServiceSources delegate, Settings settings, BufferAllocator allocator, Clock clock)
      throws IOException {
    this.delegate = delegate;
    this.settings = settings;
    this.clock = clock;
    this.allocator = allocator.newChildAllocator("result-cache", 0, Long.MAX_VALUE);
    Files.createDirectories(settings.dir());
    try (Stream<Path> old = Files.list(settings.dir())) {
      for (Path p : old.toList()) {
        if (p.getFileName().toString().endsWith(".arrows")) Files.deleteIfExists(p);
      }
    }
  }

  public Settings settings() {
    return settings;
  }

  @Override
  public ServiceScan open(ServiceCatalog.Entry service, ScanRequest request, BufferAllocator allocator)
      throws IOException {
    return open(service, request, allocator, null);
  }

  @Override
  public ServiceScan open(ServiceCatalog.Entry service, ScanRequest request, BufferAllocator queryAllocator,
                          String user) throws IOException {
    Duration ttl = ttl(service);
    if (closed || ttl == null || QueryContext.isDraft(service)) {
      bypassed.incrementAndGet();
      ServiceScan s = user == null ? delegate.open(service, request, queryAllocator)
          : delegate.open(service, request, queryAllocator, user);
      s.stats().cache = OFF;
      return s;
    }
    Schema expected = ArrowTypes.sourceSchema(service.definition(), request.columns());
    Key key = Key.of(service, request, user);
    Entry e;
    String how;
    synchronized (this) {
      sweep();
      e = index.get(key.id());
      if (e != null && e.usable()) {
        how = e.state == State.COMPLETE ? HIT : SHARED;
      } else {
        e = wider(key);
        if (e != null) {
          how = HIT;
        } else {
          e = new Entry(key, settings.dir().resolve(names.incrementAndGet() + "-" + key.id().substring(0, 16)
              + ".arrows"), clock.instant(), clock.instant().plus(ttl));
          // The file exists before anyone can find the entry: a query joining the fill opens it at once.
          Files.createFile(e.file);
          index.put(key.id(), e);
          all.add(e);
          how = MISS;
        }
      }
      e.readers++;
      e.lastUsed = clock.instant();
    }
    (how.equals(HIT) ? hits : how.equals(SHARED) ? shared : misses).incrementAndGet();
    if (how.equals(MISS)) {
      try {
        e.start(user == null ? delegate.open(service, request, this.allocator)
            : delegate.open(service, request, this.allocator, user), expected);
      } catch (IOException | RuntimeException ex) {
        e.fail(ex instanceof IOException io ? io : new IOException(ex.getMessage(), ex));
        release(e);
        throw ex;
      }
    }
    CachedScan scan = new CachedScan(e, expected, queryAllocator, request.columns());
    scan.stats.cache = how;
    return scan;
  }

  /** The TTL for a service, or null when its cache is off. */
  private Duration ttl(ServiceCatalog.Entry service) {
    ServiceDefinition.Cache c = service.definition().cache();
    if (c != null && !c.enabled()) return null;
    Duration t = c == null || c.ttlSeconds() <= 0 ? settings.defaultTtl() : Duration.ofSeconds(c.ttlSeconds());
    if (t.compareTo(settings.maxTtl()) > 0) t = settings.maxTtl();
    return t.isZero() || t.isNegative() ? null : t;
  }

  /** The smallest complete entry that holds every row the request may need (design 5.5). */
  private Entry wider(Key k) {
    Entry best = null;
    for (Entry e : index.values()) {
      if (!e.usable() || e.state != State.COMPLETE || !e.key.answers(k)) continue;
      if (best == null || e.bytes.get() < best.bytes.get()) best = e;
    }
    return best;
  }

  /** Drops expired entries that nobody reads. Called with the monitor held. */
  private void sweep() {
    Instant now = clock.instant();
    for (Entry e : List.copyOf(index.values())) {
      if (e.expires.isBefore(now) || e.expires.equals(now)) drop(e);
    }
  }

  /** Takes an entry out of the index; its file goes once nobody reads or fills it. Called with the monitor held. */
  private void drop(Entry e) {
    index.remove(e.key.id(), e);
    e.doomed = true;
    deleteIfIdle(e);
  }

  private void deleteIfIdle(Entry e) {
    if (e.doomed && e.readers == 0 && e.state != State.FILLING && all.remove(e)) {
      try {
        Files.deleteIfExists(e.file);
      } catch (IOException ignored) {
        // the next start empties the folder
      }
      bytes.addAndGet(-e.bytes.get());
    }
  }

  /** A reader is done with an entry. A filling entry nobody reads any more is cancelled at its source. */
  private void release(Entry e) {
    ServiceScan toCancel = null;
    synchronized (this) {
      e.readers--;
      if (e.readers == 0 && e.state == State.FILLING) {
        toCancel = e.source;
        e.doomed = true;
        index.remove(e.key.id(), e);
      }
      deleteIfIdle(e);
    }
    if (toCancel != null) toCancel.cancel();
  }

  /** The fill grew by some bytes: keep the budget and the largest entry. */
  private void grew(Entry e, long by) {
    bytes.addAndGet(by);
    synchronized (this) {
      if (!e.doomed && e.bytes.get() > settings.maxEntryBytes()) {
        oversize.incrementAndGet();
        drop(e); // still written for its readers; never offered again
      }
      evictToBudget(e);
    }
  }

  /** Least recently used complete entries go first. Called with the monitor held. */
  private void evictToBudget(Entry keep) {
    if (bytes.get() <= settings.budgetBytes()) return;
    List<Entry> candidates = new ArrayList<>();
    for (Entry e : index.values()) if (e != keep && e.state == State.COMPLETE) candidates.add(e);
    candidates.sort(Comparator.comparing((Entry e) -> e.readers > 0).thenComparing(e -> e.lastUsed));
    for (Entry e : candidates) {
      if (bytes.get() <= settings.budgetBytes()) return;
      evictions.incrementAndGet();
      drop(e);
    }
  }

  /** Drops every entry of a service (published again, changed or unpublished). */
  public int invalidate(String qualifiedName) {
    return clear(qualifiedName).entries();
  }

  /** What a clear dropped. */
  public record Cleared(int entries, long bytes) {}

  /** Drops the entries of one service, or of all when {@code qualifiedName} is null (an administrator's clear). */
  public synchronized Cleared clear(String qualifiedName) {
    int n = 0;
    long b = 0;
    for (Entry e : List.copyOf(index.values())) {
      if (qualifiedName == null || e.key.service().equalsIgnoreCase(qualifiedName)) {
        n++;
        b += e.bytes.get();
        drop(e);
      }
    }
    return new Cleared(n, b);
  }

  public Stats stats() {
    return new Stats(hits.get(), shared.get(), misses.get(), bypassed.get(), oversize.get(), evictions.get(),
        index.size(), bytes.get(), settings.budgetBytes(), settings.maxEntryBytes());
  }

  /** The entries now, for the console; of one service, or all when null. */
  public synchronized List<EntryInfo> entries(String qualifiedName) {
    List<EntryInfo> out = new ArrayList<>();
    for (Entry e : index.values()) {
      if (qualifiedName != null && !e.key.service().equalsIgnoreCase(qualifiedName)) continue;
      out.add(new EntryInfo(e.key.service(), e.key.version(), e.key.columns().size(), e.key.filters().size(),
          e.key.limit(), e.state.name().toLowerCase(java.util.Locale.ROOT), e.bytes.get(), e.created, e.expires,
          e.readers));
    }
    out.sort(Comparator.comparing(EntryInfo::service).thenComparing(EntryInfo::created));
    return out;
  }

  @Override
  public void close() {
    closed = true;
    List<ServiceScan> filling = new ArrayList<>();
    synchronized (this) {
      for (Entry e : all) if (e.state == State.FILLING && e.source != null) filling.add(e.source);
      for (Entry e : List.copyOf(index.values())) drop(e);
    }
    filling.forEach(ServiceScan::cancel);
    // The fills hold the cache's memory: let them see the cancel before it is released.
    long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
    for (Thread t : List.copyOf(fills)) {
      try {
        t.join(Math.max(1, (until - System.nanoTime()) / 1_000_000));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    try {
      allocator.close();
    } catch (IllegalStateException e) {
      // a fill that did not stop in time still holds memory; the process is going away
    }
  }

  /* ------------------------------------------------------------------------------------------------------ key */

  /**
   * What makes two scans the same. Values in filters and parameters are part of it but never shown: the id is a hash.
   */
  record Key(String id, String user, String service, String stamp, String version, List<String> columns,
             Set<String> filters, Long limit, String parameters) {

    /** A key for scans without a caller (tests, tools): only shared with other scans without one. */
    static Key of(ServiceCatalog.Entry service, ScanRequest r) {
      return of(service, r, null);
    }

    static Key of(ServiceCatalog.Entry service, ScanRequest r, String user) {
      String name = service.definition().qualifiedName().toLowerCase(java.util.Locale.ROOT);
      Set<String> filters = new HashSet<>();
      for (ScanRequest.PushedFilter f : r.filters()) filters.add(canonical(f));
      String params = new TreeMap<>(r.parameters()).toString();
      String who = user == null ? "" : "user:" + user;
      String text = who + "\n" + name + "\n" + service.stamp() + "\n" + service.definition().publishedAt() + "\n" + r.columns() + "\n" + new java.util.TreeSet<>(filters)
          + "\n" + r.limit() + "\n" + params;
      return new Key(sha256(text), who, name, service.stamp() + "@" + service.definition().publishedAt(), service.definition().pipeline().version(),
          List.copyOf(r.columns()), Set.copyOf(filters), r.limit(), params);
    }

    /** Whether an entry with this key holds every row a scan with {@code k} may need. */
    boolean answers(Key k) {
      if (!user.equals(k.user)) return false; // never across users: the scan ran as this one
      if (!service.equals(k.service) || !stamp.equals(k.stamp) || !parameters.equals(k.parameters)) return false;
      if (!columns.containsAll(k.columns) || !k.filters.containsAll(filters)) return false;
      if (limit == null) return true;
      return k.limit != null && k.limit <= limit && filters.equals(k.filters);
    }

    /** A filter with its values' types, so '1' and 1 differ. */
    static String canonical(ScanRequest.PushedFilter f) {
      StringBuilder b = new StringBuilder().append(f.op()).append('(').append(f.column());
      for (Object v : f.values()) {
        b.append(',');
        if (v instanceof ScanRequest.PushedFilter t) b.append(canonical(t));
        else b.append(v == null ? "null" : v.getClass().getSimpleName() + ":" + v);
      }
      return b.append(')').toString();
    }

    static String sha256(String s) {
      try {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
      } catch (NoSuchAlgorithmException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  /* ---------------------------------------------------------------------------------------------------- entry */

  enum State { FILLING, COMPLETE, FAILED }

  /** One file. Its fields change under the cache's monitor; readers wait on the entry itself. */
  final class Entry {
    final Key key;
    final Path file;
    final Instant created;
    final Instant expires;
    final AtomicLong bytes = new AtomicLong();
    volatile State state = State.FILLING;
    volatile IOException failure;
    volatile boolean doomed;
    volatile String pushDown;
    /** The scan stopped at its row limit (CWDI-517): every query served from this entry gets the same warning. */
    volatile boolean cut;
    int readers;
    Instant lastUsed;
    ServiceScan source;

    Entry(Key key, Path file, Instant created, Instant expires) {
      this.key = key;
      this.file = file;
      this.created = created;
      this.expires = expires;
      this.lastUsed = created;
    }

    boolean usable() {
      return !doomed && state != State.FAILED && clock.instant().isBefore(expires);
    }

    /** Starts the fill: the scan's batches go to the file on their own thread, as fast as the source gives them. */
    void start(ServiceScan scan, Schema expected) throws IOException {
      this.source = scan;
      FileOutputStream out = new FileOutputStream(file.toFile());
      Thread t = new Thread(() -> {
        try {
          fill(scan, out);
        } finally {
          fills.remove(Thread.currentThread());
        }
      }, "hds-cache-fill-" + key.id().substring(0, 8));
      t.setDaemon(true);
      fills.add(t);
      t.start();
    }

    private void fill(ServiceScan scan, FileOutputStream out) {
      try (scan; out) {
        ArrowReader in = scan.reader();
        VectorSchemaRoot root = in.getVectorSchemaRoot();
        try (ArrowStreamWriter w = new ArrowStreamWriter(root, null, Channels.newChannel(out))) {
          w.start();
          written(out);
          while (in.loadNextBatch()) {
            w.writeBatch();
            written(out);
          }
          w.end();
          written(out);
        }
        pushDown = scan.stats().pushDown;
        cut = scan.stats().cut;
        finish(State.COMPLETE, null);
      } catch (IOException | RuntimeException e) {
        finish(State.FAILED, e instanceof IOException io ? io : new IOException(e.getMessage(), e));
      }
    }

    private long seen;

    private void written(FileOutputStream out) throws IOException {
      long now = out.getChannel().position();
      long by = now - seen;
      seen = now;
      this.bytes.set(now);
      if (by > 0) grew(this, by);
      synchronized (this) {
        notifyAll();
      }
    }

    void fail(IOException e) {
      finish(State.FAILED, e);
    }

    private void finish(State s, IOException e) {
      synchronized (ResultCache.this) {
        failure = e;
        state = s;
        source = null;
        if (s == State.FAILED) {
          index.remove(key.id(), this);
          doomed = true;
        }
        deleteIfIdle(this);
      }
      synchronized (this) {
        notifyAll();
      }
    }
  }

  /* -------------------------------------------------------------------------------------------- reading a file */

  /** The file as a stream that waits at its end while the fill goes on, and fails when the fill fails. */
  static final class Tail extends InputStream {
    private final Entry e;
    private final RandomAccessFile f;
    private final AtomicBoolean cancelled;

    Tail(Entry e, AtomicBoolean cancelled) throws IOException {
      this.e = e;
      this.f = new RandomAccessFile(e.file.toFile(), "r");
      this.cancelled = cancelled;
    }

    @Override
    public int read() throws IOException {
      byte[] one = new byte[1];
      int n = read(one, 0, 1);
      return n < 0 ? -1 : one[0] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      if (len == 0) return 0;
      while (true) {
        if (cancelled.get()) throw new IOException("the scan was cancelled");
        State s = e.state;
        int n = f.read(b, off, len);
        if (n > 0) return n;
        if (s == State.COMPLETE) return -1;
        if (s == State.FAILED) {
          throw new IOException(e.failure == null ? "the scan failed" : e.failure.getMessage(), e.failure);
        }
        synchronized (e) {
          if (e.state == State.FILLING && f.getFilePointer() >= e.bytes.get()) {
            try {
              e.wait(100);
            } catch (InterruptedException x) {
              Thread.currentThread().interrupt();
              throw new IOException("interrupted while waiting for the scan");
            }
          }
        }
      }
    }

    @Override
    public void close() throws IOException {
      f.close();
    }
  }

  /** A query's view of an entry: its columns, in its order, read from the file. */
  private final class CachedScan implements ServiceScan {
    private final Entry entry;
    private final Stats stats = new Stats();
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final AtomicBoolean released = new AtomicBoolean();
    private final Reader reader;

    CachedScan(Entry entry, Schema expected, BufferAllocator allocator, List<String> columns) {
      this.entry = entry;
      this.reader = new Reader(allocator, expected, columns);
    }

    @Override
    public ArrowReader reader() {
      return reader;
    }

    @Override
    public void cancel() {
      if (cancelled.compareAndSet(false, true)) stats.cancelledAtNanos = System.nanoTime();
      synchronized (entry) {
        entry.notifyAll();
      }
      releaseOnce();
    }

    @Override
    public Stats stats() {
      return stats;
    }

    @Override
    public void close() {
      try {
        reader.close();
      } catch (IOException ignored) {
        // nothing left to do
      }
      releaseOnce();
    }

    private void releaseOnce() {
      if (released.compareAndSet(false, true)) {
        stats.stoppedAtNanos = System.nanoTime();
        release(entry);
      }
    }

    final class Reader extends ArrowReader {
      private final Schema expected;
      private final List<String> columns;
      private ArrowStreamReader stream;
      private IOException failure;

      Reader(BufferAllocator allocator, Schema expected, List<String> columns) {
        super(allocator);
        this.expected = expected;
        this.columns = columns;
      }

      @Override
      protected Schema readSchema() {
        return expected;
      }

      @Override
      public synchronized boolean loadNextBatch() throws IOException {
        if (failure != null) throw failure;
        try {
          return next();
        } catch (IOException e) {
          failure = cancelled.get() ? new IOException("the scan of " + entry.key.service() + " was cancelled", e) : e;
          throw failure;
        }
      }

      private boolean next() throws IOException {
        if (cancelled.get()) throw new IOException("the scan was cancelled");
        if (stats.finished) return false;
        if (stream == null) stream = new ArrowStreamReader(new Tail(entry, cancelled), allocator);
        if (!stream.loadNextBatch()) {
          // The end marker is written just before the fill says how it ended: wait for that, then trust it.
          State end = settled();
          if (end == State.FAILED) {
            throw new IOException(entry.failure == null ? "the scan failed" : entry.failure.getMessage(),
                entry.failure);
          }
          if (end != State.COMPLETE) throw new IOException("the scan ended early");
          stats.cut = entry.cut;
          stats.pushDown = stats.cache.equals(HIT) ? null : entry.pushDown;
          stats.finished = true;
          return false;
        }
        VectorSchemaRoot from = stream.getVectorSchemaRoot();
        List<FieldVector> picked = new ArrayList<>(columns.size());
        for (Field f : expected.getFields()) picked.add(from.getVector(f.getName()));
        VectorSchemaRoot view = new VectorSchemaRoot(expected.getFields(), picked, from.getRowCount());
        try (ArrowRecordBatch batch = new VectorUnloader(view).getRecordBatch()) {
          new VectorLoader(getVectorSchemaRoot()).load(batch);
        }
        int rows = getVectorSchemaRoot().getRowCount();
        stats.rowsRead.addAndGet(rows);
        stats.rowsReturned.addAndGet(rows);
        stats.batches.incrementAndGet();
        return true;
      }

      /** The entry's state once its fill has ended (or the scan is cancelled). */
      private State settled() throws IOException {
        synchronized (entry) {
          while (entry.state == State.FILLING) {
            if (cancelled.get()) throw new IOException("the scan was cancelled");
            try {
              entry.wait(100);
            } catch (InterruptedException x) {
              Thread.currentThread().interrupt();
              throw new IOException("interrupted while waiting for the scan");
            }
          }
          return entry.state;
        }
      }

      @Override
      public long bytesRead() {
        return stream == null ? 0 : stream.bytesRead();
      }

      @Override
      protected void closeReadSource() throws IOException {
        if (stream != null) stream.close();
      }
    }
  }
}
