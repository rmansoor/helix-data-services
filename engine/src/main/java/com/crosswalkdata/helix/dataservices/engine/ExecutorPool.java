package com.crosswalkdata.helix.dataservices.engine;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.duckdb.DuckDBConnection;

/**
 * Warm, locked-down executor instances: one per admission slot (CWDI-489 design change 1). A query takes a slot and
 * gets a cheap {@code duplicate()} connection to the slot's instance, so it skips the ~30 ms instance start-up. A slot
 * runs one query at a time, so each query still has its own memory, thread and spill limits; per-query objects live
 * on the query's own connection and go with it. An instance is replaced after {@code queriesPerInstance} queries, or
 * after a query that failed inside the executor.
 */
final class ExecutorPool implements AutoCloseable {

  /** One admission slot and its executor instance. */
  final class Slot {
    final int index;
    final Path tempDir;
    DuckDBConnection instance;
    int queries;

    Slot(int index) throws SQLException, IOException {
      this.index = index;
      this.tempDir = settings.workRoot().resolve("slot-" + index);
      open();
    }

    private void open() throws SQLException, IOException {
      deleteTree(tempDir);
      Files.createDirectories(tempDir);
      Properties p = new Properties();
      p.setProperty("jdbc_stream_results", "true");
      // The driver directly, not DriverManager: inside the Helix server this runs in the plugin's own class loader,
      // where DriverManager (loaded by the JDK, registered from the web application) never sees DuckDB's driver.
      Connection c = new org.duckdb.DuckDBDriver().connect("jdbc:duckdb:", p);
      if (c == null) throw new SQLException("DuckDB refused jdbc:duckdb:");
      try (Statement st = c.createStatement()) {
        st.execute("SET threads = " + settings.threads());
        st.execute("SET memory_limit = '" + settings.memoryLimit() + "'");
        st.execute("SET temp_directory = '" + tempDir.toAbsolutePath().toString().replace("'", "''") + "'");
        st.execute("SET max_temp_directory_size = '" + settings.maxTempSize() + "'");
        st.execute("SET autoinstall_known_extensions = false");
        st.execute("SET autoload_known_extensions = false");
        st.execute("SET enable_external_access = false");
        st.execute("SET lock_configuration = true");
      } catch (SQLException e) {
        c.close();
        throw e;
      }
      instance = c.unwrap(DuckDBConnection.class);
      queries = 0;
      instancesStarted.incrementAndGet();
    }

    void recycle() {
      try {
        instance.close();
      } catch (SQLException ignored) {
        // replaced anyway
      }
      try {
        open();
      } catch (SQLException | IOException e) {
        instance = null; // reopened on next acquire
      }
    }
  }

  /** A slot lent to one query. Close it exactly once. */
  final class Lease implements AutoCloseable {
    final Slot slot;
    final DuckDBConnection connection;
    boolean broken;
    private boolean closed;

    Lease(Slot slot, DuckDBConnection connection) {
      this.slot = slot;
      this.connection = connection;
    }

    @Override
    public synchronized void close() {
      if (closed) return;
      closed = true;
      try {
        connection.close();
      } catch (SQLException e) {
        broken = true;
      }
      // an instance that spilled keeps its spill files; a fresh one gives the disk back at once
      if (broken || ++slot.queries >= settings.queriesPerInstance() || treeSize(slot.tempDir) > 0) slot.recycle();
      free.offer(slot);
    }
  }

  private final EngineSettings settings;
  private final BlockingQueue<Slot> free;
  private final List<Slot> all = new ArrayList<>();
  final AtomicLong instancesStarted = new AtomicLong();

  ExecutorPool(EngineSettings settings) throws SQLException, IOException {
    this.settings = settings;
    this.free = new ArrayBlockingQueue<>(settings.slots());
    for (int i = 0; i < settings.slots(); i++) {
      Slot s = new Slot(i);
      all.add(s);
      free.add(s);
    }
  }

  /** Waits for a free slot, up to the admission wait. */
  Lease acquire() throws SQLException {
    Slot s;
    try {
      s = free.poll(settings.admissionWait().toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new EngineException("HDS-CANCELLED", "interrupted while waiting for a free query slot");
    }
    if (s == null) {
      throw new EngineException("HDS-BUSY", "all " + settings.slots() + " query slots are busy; try again later");
    }
    try {
      if (s.instance == null) s.open();
      return new Lease(s, (DuckDBConnection) s.instance.duplicate());
    } catch (SQLException | IOException | RuntimeException e) {
      s.recycle();
      free.offer(s);
      throw new EngineException("HDS-RESOURCES", "could not start a query executor: " + e.getMessage(), e);
    }
  }

  int freeSlots() {
    return free.size();
  }

  @Override
  public void close() {
    for (Slot s : all) {
      try {
        if (s.instance != null) s.instance.close();
      } catch (SQLException ignored) {
        // shutting down
      }
      deleteTree(s.tempDir);
    }
  }

  static long treeSize(Path dir) {
    if (dir == null || !Files.exists(dir)) return 0;
    try (Stream<Path> s = Files.walk(dir)) {
      return s.filter(Files::isRegularFile).mapToLong(f -> {
        try {
          return Files.size(f);
        } catch (IOException e) {
          return 0;
        }
      }).sum();
    } catch (IOException | java.io.UncheckedIOException e) {
      return 0;
    }
  }

  static void deleteTree(Path dir) {
    if (dir == null || !Files.exists(dir)) return;
    try (Stream<Path> s = Files.walk(dir)) {
      s.sorted(Comparator.reverseOrder()).forEach(f -> f.toFile().delete());
    } catch (IOException | java.io.UncheckedIOException ignored) {
      // best effort
    }
  }
}
