package com.crosswalkdata.helix.dataservices.engine;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** CWDI-499: global, per-user and per-service limits with one queue and a wait limit. */
class AdmissionTest {

  @Test
  void eachLimitHoldsAndTheBusyErrorSaysWhich() {
    Admission a = new Admission(3, 2, 2, Duration.ofMillis(100));
    Admission.Ticket u1 = a.admit("ann", Set.of("main.orders"));
    Admission.Ticket u2 = a.admit("ann", Set.of("main.customers"));
    EngineException user = assertThrows(EngineException.class, () -> a.admit("ann", Set.of("main.other")));
    assertEquals("HDS-BUSY", user.code());
    assertTrue(user.getMessage().contains("per-user limit"), user.getMessage());
    assertTrue(user.getMessage().contains("100 ms"), user.getMessage());

    Admission.Ticket b1 = a.admit("bob", Set.of("main.orders"));
    EngineException service = assertThrows(EngineException.class, () -> a.admit("cid", Set.of("main.orders")));
    assertTrue(service.getMessage().contains("main.orders") && service.getMessage().contains("per-service limit"),
        service.getMessage());

    EngineException global = assertThrows(EngineException.class, () -> a.admit("cid", Set.of("main.x")));
    assertTrue(global.getMessage().contains("all 3 query slots are busy"), global.getMessage());
    assertEquals(3, a.running());
    assertEquals(0, a.queued(), "a refused query leaves the queue");

    u1.close();
    u1.close(); // twice is harmless
    assertEquals(2, a.running());
    a.admit("cid", Set.of("main.x")).close();
    u2.close();
    b1.close();
    assertEquals(0, a.running());
  }

  @Test
  void zeroMeansNoLimitOfItsOwnAndAnUnknownUserHasNone() {
    Admission a = new Admission(4, 0, 0, Duration.ZERO);
    List<Admission.Ticket> t = new ArrayList<>();
    for (int i = 0; i < 4; i++) t.add(a.admit(i % 2 == 0 ? null : "ann", Set.of("main.orders")));
    assertThrows(EngineException.class, () -> a.admit("bob", Set.of()));
    t.forEach(Admission.Ticket::close);
  }

  @Test
  void aWaiterStartsWhenRoomFrees() throws Exception {
    Admission a = new Admission(1, 0, 0, Duration.ofSeconds(5));
    Admission.Ticket first = a.admit("ann", Set.of());
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      Future<Admission.Ticket> second = pool.submit(() -> a.admit("bob", Set.of()));
      waitFor(() -> a.queued() == 1);
      first.close();
      second.get(2, TimeUnit.SECONDS).close();
    } finally {
      pool.shutdownNow();
    }
  }

  /** A waiter held by its own user's limit doesn't hold up a later query that can start. */
  @Test
  void aWaiterHeldByItsOwnLimitDoesNotBlockOthers() throws Exception {
    Admission a = new Admission(4, 1, 0, Duration.ofSeconds(5));
    Admission.Ticket ann = a.admit("ann", Set.of());
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<Admission.Ticket> annAgain = pool.submit(() -> a.admit("ann", Set.of()));
      waitFor(() -> a.queued() == 1);
      Future<Admission.Ticket> bob = pool.submit(() -> a.admit("bob", Set.of()));
      bob.get(2, TimeUnit.SECONDS).close();
      assertFalse(annAgain.isDone());
      ann.close();
      annAgain.get(2, TimeUnit.SECONDS).close();
    } finally {
      pool.shutdownNow();
    }
  }

  /** Among queries that fit, first come, first served. */
  @Test
  void theQueueIsFirstComeFirstServed() throws Exception {
    Admission a = new Admission(1, 0, 0, Duration.ofSeconds(10));
    Admission.Ticket first = a.admit("x", Set.of());
    List<String> order = Collections.synchronizedList(new ArrayList<>());
    ExecutorService pool = Executors.newFixedThreadPool(5);
    List<Future<?>> all = new ArrayList<>();
    try {
      for (int i = 0; i < 5; i++) {
        String name = "u" + i;
        all.add(pool.submit(() -> {
          try (Admission.Ticket t = a.admit(name, Set.of())) {
            order.add(name);
          }
          return null;
        }));
        int queued = i + 1;
        waitFor(() -> a.queued() == queued);
      }
      first.close();
      for (Future<?> f : all) f.get(5, TimeUnit.SECONDS);
      assertEquals(List.of("u0", "u1", "u2", "u3", "u4"), order);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void anInterruptedWaiterLeavesTheQueue() throws Exception {
    Admission a = new Admission(1, 0, 0, Duration.ofSeconds(10));
    Admission.Ticket first = a.admit("x", Set.of());
    CountDownLatch done = new CountDownLatch(1);
    AtomicInteger code = new AtomicInteger();
    Thread t = new Thread(() -> {
      try {
        a.admit("y", Set.of());
      } catch (EngineException e) {
        code.set(e.code().equals("HDS-CANCELLED") ? 1 : 2);
      }
      done.countDown();
    });
    t.start();
    waitFor(() -> a.queued() == 1);
    t.interrupt();
    assertTrue(done.await(2, TimeUnit.SECONDS));
    assertEquals(1, code.get());
    assertEquals(0, a.queued());
    first.close();
  }

  /** The story's test idea at the admission level: 100 queries from 10 users, no errors, a fair split. */
  @Test
  void aHundredQueriesFromTenUsersAllRunAndShareFairly() throws Exception {
    Admission a = new Admission(8, 2, 0, Duration.ofSeconds(30));
    AtomicInteger peak = new AtomicInteger();
    int[] peakPerUser = new int[10];
    int[] nowPerUser = new int[10];
    ExecutorService pool = Executors.newFixedThreadPool(100);
    List<Future<?>> all = new ArrayList<>();
    try {
      for (int i = 0; i < 100; i++) {
        int u = i % 10;
        all.add(pool.submit(() -> {
          try (Admission.Ticket t = a.admit("user" + u, Set.of("main.orders"))) {
            peak.accumulateAndGet(a.running(), Math::max);
            synchronized (peakPerUser) {
              nowPerUser[u]++;
              peakPerUser[u] = Math.max(peakPerUser[u], nowPerUser[u]);
            }
            Thread.sleep(5);
            synchronized (peakPerUser) {
              nowPerUser[u]--;
            }
          }
          return null;
        }));
      }
      for (Future<?> f : all) f.get(30, TimeUnit.SECONDS);
    } finally {
      pool.shutdownNow();
    }
    assertTrue(peak.get() <= 8, "global limit " + peak.get());
    for (int p : peakPerUser) assertTrue(p <= 2, "per-user limit " + p);
    assertEquals(0, a.running());
    assertEquals(0, a.queued());
  }

  private static void waitFor(java.util.function.BooleanSupplier c) throws InterruptedException {
    long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (!c.getAsBoolean() && System.nanoTime() < until) Thread.sleep(5);
    assertTrue(c.getAsBoolean(), "condition not reached");
  }
}
