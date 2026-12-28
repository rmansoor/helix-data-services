package com.crosswalkdata.helix.dataservices.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

/**
 * The query history in files: one file of JSON lines per day (UTC), {@code queries-YYYY-MM-DD.jsonl}, in a folder
 * only the server reads. Files older than the retention time are deleted at start and when the day changes. A plan
 * longer than 8,000 characters is cut.
 */
public final class FileQueryHistory implements QueryHistory {
  private static final System.Logger LOG = System.getLogger(FileQueryHistory.class.getName());
  static final int MAX_PLAN = 8_000;
  private static final String PREFIX = "queries-";
  private static final String SUFFIX = ".jsonl";

  private final Path dir;
  private final int retentionDays;
  private final Clock clock;
  private final ObjectMapper json = new ObjectMapper().registerModule(new JavaTimeModule())
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
  private LocalDate purgedOn;

  public FileQueryHistory(Path dir, int retentionDays, Clock clock) throws IOException {
    if (retentionDays < 1) throw new IllegalArgumentException("the history keeps at least 1 day");
    this.dir = dir;
    this.retentionDays = retentionDays;
    this.clock = clock;
    Files.createDirectories(dir);
    purge(today());
  }

  @Override
  public synchronized void record(Entry e) {
    try {
      LocalDate day = today();
      if (!day.equals(purgedOn)) purge(day);
      Entry cut = e.plan() != null && e.plan().length() > MAX_PLAN
          ? new Entry(e.queryId(), e.user(), e.started(), e.queueMillis(), e.millis(), e.rows(), e.outcome(),
              e.message(), e.plan().substring(0, MAX_PLAN) + "\n…", e.spillBytes(), e.scans(), e.bytes(), e.sqlHash())
          : e;
      try (Writer w = Files.newBufferedWriter(file(day), StandardCharsets.UTF_8, StandardOpenOption.CREATE,
          StandardOpenOption.APPEND)) {
        w.write(json.writeValueAsString(cut));
        w.write('\n');
      }
    } catch (IOException | RuntimeException ex) {
      LOG.log(System.Logger.Level.WARNING, "A query couldn't be written to the history: " + ex);
    }
  }

  @Override
  public synchronized List<Entry> read(Instant from, Instant to, String user, int limit) {
    List<Entry> out = new ArrayList<>();
    LocalDate first = from.atZone(ZoneOffset.UTC).toLocalDate();
    for (LocalDate d = to.atZone(ZoneOffset.UTC).toLocalDate(); !d.isBefore(first) && out.size() < limit;
         d = d.minusDays(1)) {
      Path f = file(d);
      if (!Files.isRegularFile(f)) continue;
      List<Entry> day = new ArrayList<>();
      try (BufferedReader r = Files.newBufferedReader(f, StandardCharsets.UTF_8)) {
        for (String line; (line = r.readLine()) != null; ) {
          if (line.isBlank()) continue;
          try {
            Entry e = json.readValue(line, Entry.class);
            if (e.started().isBefore(from) || e.started().isAfter(to)) continue;
            if (user != null && !user.equals(e.user())) continue;
            day.add(e);
          } catch (IOException | RuntimeException bad) {
            // a line cut by a crash: skip it
          }
        }
      } catch (IOException ex) {
        LOG.log(System.Logger.Level.WARNING, "The query history file " + f.getFileName() + " can't be read: " + ex);
      }
      Collections.reverse(day);
      for (Entry e : day) {
        if (out.size() >= limit) break;
        out.add(e);
      }
    }
    return out;
  }

  private LocalDate today() {
    return LocalDate.now(clock.withZone(ZoneOffset.UTC));
  }

  private Path file(LocalDate day) {
    return dir.resolve(PREFIX + day + SUFFIX);
  }

  private void purge(LocalDate today) {
    purgedOn = today;
    LocalDate oldest = today.minusDays(retentionDays - 1L);
    try (Stream<Path> files = Files.list(dir)) {
      files.filter(f -> {
        String n = f.getFileName().toString();
        if (!n.startsWith(PREFIX) || !n.endsWith(SUFFIX)) return false;
        try {
          return LocalDate.parse(n.substring(PREFIX.length(), n.length() - SUFFIX.length())).isBefore(oldest);
        } catch (RuntimeException e) {
          return false;
        }
      }).forEach(f -> {
        try {
          Files.deleteIfExists(f);
        } catch (IOException e) {
          LOG.log(System.Logger.Level.WARNING, "Old query history " + f.getFileName() + " can't be deleted: " + e);
        }
      });
    } catch (IOException e) {
      LOG.log(System.Logger.Level.WARNING, "The query history folder can't be listed: " + e);
    }
  }
}
