package com.crosswalkdata.helix.dataservices.flight;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Locks out a client address after repeated failed sign-ins, the way the Helix server's sign-in page does: by
 * default 10 failures, counted per client address, each failure keeping the count for 24 hours; a successful sign-in
 * clears it. While locked out, even correct credentials are refused, so a password cannot be found by guessing.
 */
public final class SignInGuard {
  private final int maxFailures;
  private final Duration window;
  private final Clock clock;
  private final Map<String, Failures> failures = new ConcurrentHashMap<>();

  private record Failures(int count, Instant last) {}

  public SignInGuard(int maxFailures, Duration window, Clock clock) {
    if (maxFailures < 1) throw new IllegalArgumentException("maxFailures must be at least 1");
    if (window.isNegative() || window.isZero()) throw new IllegalArgumentException("window must be positive");
    this.maxFailures = maxFailures;
    this.window = window;
    this.clock = clock;
  }

  /** The server sign-in page's settings: 10 failures, kept for 24 hours. */
  public static SignInGuard defaults() {
    return new SignInGuard(10, Duration.ofHours(24), Clock.systemUTC());
  }

  public boolean isBlocked(String key) {
    Failures f = current(key);
    return f != null && f.count >= maxFailures;
  }

  public void failed(String key) {
    Instant now = clock.instant();
    failures.compute(key, (k, f) -> f == null || expired(f, now) ? new Failures(1, now) : new Failures(f.count + 1,
        now));
    if (failures.size() > 100_000) failures.entrySet().removeIf(e -> expired(e.getValue(), now));
  }

  public void succeeded(String key) {
    failures.remove(key);
  }

  /** Failed attempts on record for a key (admin view and tests). */
  public int failures(String key) {
    Failures f = current(key);
    return f == null ? 0 : f.count;
  }

  /** Unblocks one key (an administrator's action). */
  public void clear(String key) {
    failures.remove(key);
  }

  public int maxFailures() {
    return maxFailures;
  }

  private Failures current(String key) {
    Failures f = failures.get(key);
    if (f != null && expired(f, clock.instant())) {
      failures.remove(key, f);
      return null;
    }
    return f;
  }

  private boolean expired(Failures f, Instant now) {
    return !f.last.plus(window).isAfter(now);
  }
}
