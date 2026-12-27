package com.crosswalkdata.helix.dataservices.engine;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Admission control (design 5.3 and 12, CWDI-499): how many queries run at once in all, per user and per service.
 * A query that can't start waits in one first-come, first-served queue up to the queue timeout, then fails with
 * HDS-BUSY saying which limit held it. A waiter held by its own limit (its user's, or one of its services') does not
 * hold up the queries behind it that could start.
 */
final class Admission {

  /** One admitted query. Close it exactly once, when the query ends. */
  final class Ticket implements AutoCloseable {
    private final String user;
    private final Set<String> services;
    private boolean closed;

    private Ticket(String user, Set<String> services) {
      this.user = user;
      this.services = services;
    }

    @Override
    public void close() {
      synchronized (Admission.this) {
        if (closed) return;
        closed = true;
        running--;
        decrement(byUser, user);
        for (String s : services) decrement(byService, s);
        Admission.this.notifyAll();
      }
    }
  }

  private record Waiter(String user, Set<String> services) {}

  private final int global;
  private final int perUser;
  private final int perService;
  private final Duration wait;
  private int running;
  private final Map<String, Integer> byUser = new HashMap<>();
  private final Map<String, Integer> byService = new HashMap<>();
  private final List<Waiter> queue = new ArrayList<>();

  /**
   * @param global     queries running at once in all (the executor slots)
   * @param perUser    queries one user may run at once; 0 for no limit of its own
   * @param perService queries that may read one service at once; 0 for no limit of its own
   * @param wait       the queue timeout
   */
  Admission(int global, int perUser, int perService, Duration wait) {
    if (global < 1) throw new IllegalArgumentException("the global limit must be at least 1");
    if (perUser < 0 || perService < 0) throw new IllegalArgumentException("limits can't be negative");
    this.global = global;
    this.perUser = perUser;
    this.perService = perService;
    this.wait = wait;
  }

  /**
   * Waits for room, in order of arrival among the queries that fit.
   *
   * @param user     who runs the query; null when unknown (tests, tools): then only the other limits apply
   * @param services the qualified names of the services the query reads
   */
  Ticket admit(String user, Set<String> services) {
    Waiter me = new Waiter(user == null ? "" : user, Set.copyOf(new LinkedHashSet<>(services)));
    long deadline = System.nanoTime() + Math.max(0, wait.toNanos());
    synchronized (this) {
      queue.add(me);
      try {
        while (true) {
          if (heldBy(me) == null && !anEarlierWaiterFits(me)) {
            queue.remove(me);
            take(me);
            notifyAll(); // the next waiter may fit too
            return new Ticket(me.user, me.services);
          }
          long left = deadline - System.nanoTime();
          if (left <= 0) {
            queue.remove(me);
            notifyAll();
            throw busy(me);
          }
          wait(Math.max(1, left / 1_000_000));
        }
      } catch (InterruptedException e) {
        queue.remove(me);
        notifyAll();
        Thread.currentThread().interrupt();
        throw new EngineException("HDS-CANCELLED", "the query was cancelled while it waited to start");
      }
    }
  }

  /** Queries running now. */
  synchronized int running() {
    return running;
  }

  /** Queries waiting to start now. */
  synchronized int queued() {
    return queue.size();
  }

  private boolean anEarlierWaiterFits(Waiter me) {
    for (Waiter w : queue) {
      if (w == me) return false;
      if (heldBy(w) == null) return true;
    }
    return false;
  }

  /** The limit that keeps this query from starting now; null when it may start. */
  private String heldBy(Waiter w) {
    if (perUser > 0 && !w.user.isEmpty() && byUser.getOrDefault(w.user, 0) >= perUser) {
      return "you already run " + perUser + " queries at once, the most one user may (per-user limit)";
    }
    if (perService > 0) {
      for (String s : w.services) {
        if (byService.getOrDefault(s, 0) >= perService) {
          return "the service " + s + " already serves " + perService + " queries at once, the most it may "
              + "(per-service limit)";
        }
      }
    }
    if (running >= global) {
      return "all " + global + " query slots are busy";
    }
    return null;
  }

  private void take(Waiter w) {
    running++;
    byUser.merge(w.user, 1, Integer::sum);
    for (String s : w.services) byService.merge(s, 1, Integer::sum);
  }

  private EngineException busy(Waiter w) {
    String why = heldBy(w);
    return new EngineException("HDS-BUSY", (why == null ? "the queries before it took the free slots" : why)
        + "; the query waited " + seconds(wait) + " to start. Try again later");
  }

  private static String seconds(Duration d) {
    return d.toMillis() < 1000 ? d.toMillis() + " ms" : d.toSeconds() + " s";
  }

  private static void decrement(Map<String, Integer> m, String key) {
    m.computeIfPresent(key, (k, v) -> v <= 1 ? null : v - 1);
  }
}
