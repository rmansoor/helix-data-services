package com.crosswalkdata.helix.dataservices.engine;

import java.util.concurrent.atomic.AtomicLong;
import org.apache.arrow.vector.ipc.ArrowReader;

/**
 * One running scan of a service: the pipeline run up to the service step, streamed as Arrow batches (on the server: a
 * Tray scan over the rows transport, CWDI-492).
 *
 * <p>The reader must end with an error, never a short normal end, when the scan fails or is cancelled.
 */
public interface ServiceScan extends AutoCloseable {

  /** The batches. Its schema has the requested columns, in order, with the types of {@link ArrowTypes#sourceField}. */
  ArrowReader reader();

  /**
   * Stops the scan at its source (the transport and the worker). Called from any thread, possibly more than once,
   * possibly before the first batch. A reader blocked in {@code loadNextBatch} must then fail promptly.
   */
  void cancel();

  /** Counters for tests, EXPLAIN ANALYZE and the query history. */
  Stats stats();

  @Override
  void close();

  /** What a scan did. */
  final class Stats {
    public final AtomicLong rowsRead = new AtomicLong();
    public final AtomicLong rowsReturned = new AtomicLong();
    public final AtomicLong batches = new AtomicLong();
    public volatile long cancelledAtNanos;
    public volatile long stoppedAtNanos;
    public volatile boolean finished;
    /** What the source did with the push-down, as its end says (such as {@code applied}); null when unknown. */
    public volatile String pushDown;
    /** How the result cache served the scan ({@link ResultCache#HIT} and the others); null without a cache. */
    public volatile String cache;
    /**
     * The scan stopped at its row limit and returned the rows read up to there (CWDI-517, only for a service that
     * asks for it): the query's result is cut and the caller must be told. False for a whole scan.
     */
    public volatile boolean cut;
  }
}
