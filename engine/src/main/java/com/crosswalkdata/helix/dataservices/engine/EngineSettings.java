package com.crosswalkdata.helix.dataservices.engine;

import java.nio.file.Path;
import java.time.Duration;

/**
 * Engine limits (design section 9, admin settings).
 *
 * @param slots                  queries that may run at once; one warm executor instance each
 * @param memoryLimit            executor memory per query, for example {@code 512MB}
 * @param threads                executor threads per query
 * @param maxTempSize            spill limit per query, for example {@code 8GB}
 * @param workRoot               folder for spill files (one sub-folder per slot)
 * @param resultBatchRows        rows per result batch
 * @param defaultTimeout         statement timeout when the caller gives none; zero for none
 * @param admissionWait          how long a query waits for a free slot before HDS-BUSY
 * @param queriesPerInstance     a slot's executor instance is replaced after this many queries (bounds any leak)
 * @param planCacheSize          cached plans
 * @param maxPerUser             queries one user may run at once; 0 for no limit of its own (CWDI-499)
 * @param maxPerService          queries that may read one service at once; 0 for no limit of its own (CWDI-499)
 */
public record EngineSettings(int slots, String memoryLimit, int threads, String maxTempSize, Path workRoot,
                             int resultBatchRows, Duration defaultTimeout, Duration admissionWait,
                             int queriesPerInstance, int planCacheSize, int maxPerUser, int maxPerService) {

  public EngineSettings {
    if (slots < 1) throw new IllegalArgumentException("slots must be at least 1");
    if (threads < 1) throw new IllegalArgumentException("threads must be at least 1");
    if (maxPerUser < 0 || maxPerService < 0) throw new IllegalArgumentException("admission limits can't be negative");
    checkSize(memoryLimit);
    checkSize(maxTempSize);
  }

  /** Sizes go into executor settings, so only plain sizes are accepted (no SQL can ride along). */
  static void checkSize(String size) {
    if (size == null || !size.matches("[0-9]{1,6}(\\.[0-9]{1,3})?\\s?(B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)")) {
      throw new IllegalArgumentException("not a size: " + size);
    }
  }

  public static EngineSettings defaults(Path workRoot) {
    return new EngineSettings(4, "512MB", 4, "8GB", workRoot, 65_536, Duration.ofMinutes(5), Duration.ofSeconds(30),
        1_000, 500, 4, 8);
  }

  public EngineSettings withSlots(int s) {
    return new EngineSettings(s, memoryLimit, threads, maxTempSize, workRoot, resultBatchRows, defaultTimeout,
        admissionWait, queriesPerInstance, planCacheSize, maxPerUser, maxPerService);
  }

  public EngineSettings withMemory(String memory, String temp) {
    return new EngineSettings(slots, memory, threads, temp, workRoot, resultBatchRows, defaultTimeout, admissionWait,
        queriesPerInstance, planCacheSize, maxPerUser, maxPerService);
  }

  public EngineSettings withThreads(int t) {
    return new EngineSettings(slots, memoryLimit, t, maxTempSize, workRoot, resultBatchRows, defaultTimeout,
        admissionWait, queriesPerInstance, planCacheSize, maxPerUser, maxPerService);
  }

  public EngineSettings withTimeouts(Duration statement, Duration admission) {
    return new EngineSettings(slots, memoryLimit, threads, maxTempSize, workRoot, resultBatchRows, statement,
        admission, queriesPerInstance, planCacheSize, maxPerUser, maxPerService);
  }

  public EngineSettings withQueriesPerInstance(int n) {
    return new EngineSettings(slots, memoryLimit, threads, maxTempSize, workRoot, resultBatchRows, defaultTimeout,
        admissionWait, n, planCacheSize, maxPerUser, maxPerService);
  }

  /** Per-user and per-service admission limits (design 12: 4 and 8 by default); 0 for no limit of its own. */
  public EngineSettings withAdmission(int perUser, int perService) {
    return new EngineSettings(slots, memoryLimit, threads, maxTempSize, workRoot, resultBatchRows, defaultTimeout,
        admissionWait, queriesPerInstance, planCacheSize, perUser, perService);
  }
}
