package com.crosswalkdata.helix.dataservices.flight;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Locks out repeated failed sign-ins, the way the Helix server's sign-in page does: by default 10 failures, each
 * failure keeping the count for 24 hours. While locked out, even correct credentials are refused, so a password cannot
 * be found by guessing.
 *
 * <p>Two counts are kept (CWDI-508):
 * <ul>
 *   <li>per client address, which a successful sign-in from that address clears, as on the server;</li>
 *   <li>per client address and user name, which only that user's own successful sign-in clears. Without it, someone
 *       with one valid account could sign in with it between guesses and keep guessing another user's password from
 *       the same address for ever.</li>
 * </ul>
 * A failure counts in both. Sign-in from an address is refused while its address count is at the limit; sign-in as a
 * user is also refused while that user's count for the address is at the limit.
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

  /** True when this user may not sign in from this address now. */
  public boolean isBlocked(String address, String user) {
    return isBlocked(address) || isBlocked(pair(address, user));
  }

  /** True only when the user's own count for the address is at the limit (the address count may not be). */
  public boolean isUserBlocked(String address, String user) {
    return isBlocked(pair(address, user));
  }

  /** A failed sign-in as this user from this address: it counts for the address and for the user there. */
  public void failed(String address, String user) {
    failed(address);
    failed(pair(address, user));
  }

  /** A successful sign-in: clears the address count and this user's count for the address, no one else's. */
  public void succeeded(String address, String user) {
    succeeded(address);
    succeeded(pair(address, user));
  }

  /** Failed attempts on record for a user from an address. */
  public int failures(String address, String user) {
    return failures(pair(address, user));
  }

  /** Unblocks one user at one address (an administrator's action). */
  public void clear(String address, String user) {
    clear(pair(address, user));
  }

  private static String pair(String address, String user) {
    return address + "\u0000" + user;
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

  /** Unblocks an address, and every user at it (an administrator's action). */
  public void clear(String address) {
    failures.remove(address);
    String users = address + "\u0000";
    failures.keySet().removeIf(k -> k.startsWith(users));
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
