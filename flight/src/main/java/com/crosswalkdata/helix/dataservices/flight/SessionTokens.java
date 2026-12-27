package com.crosswalkdata.helix.dataservices.flight;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Short-lived session tokens handed out after a user/password sign-in. A token is 256 random bits; only its SHA-256
 * hash is kept, so a memory dump does not reveal live tokens. A token ends when it has been idle for the idle TTL, when
 * it reaches its maximum lifetime, or at sign-out.
 */
public final class SessionTokens {
  private static final SecureRandom RANDOM = new SecureRandom();

  private final Duration idleTtl;
  private final Duration maxLifetime;
  private final int maxSessions;
  private final Clock clock;
  private final Map<String, Session> sessions = new ConcurrentHashMap<>();

  /** A live session. {@code id} is the token hash: safe to show in logs and admin views. */
  public record Session(String id, Caller caller, Instant created, Instant lastUsed) {}

  public SessionTokens(Duration idleTtl, Duration maxLifetime, int maxSessions, Clock clock) {
    if (idleTtl.isNegative() || idleTtl.isZero()) throw new IllegalArgumentException("idleTtl must be positive");
    if (maxLifetime.compareTo(idleTtl) < 0) throw new IllegalArgumentException("maxLifetime must be at least idleTtl");
    this.idleTtl = idleTtl;
    this.maxLifetime = maxLifetime;
    this.maxSessions = maxSessions;
    this.clock = clock;
  }

  /** 30 minutes idle, 12 hours at most, 10,000 sessions. */
  public static SessionTokens defaults() {
    return new SessionTokens(Duration.ofMinutes(30), Duration.ofHours(12), 10_000, Clock.systemUTC());
  }

  /** Starts a session; returns the token to send to the client (the only time it exists in clear). */
  public String issue(Caller caller) {
    Instant now = clock.instant();
    if (sessions.size() >= maxSessions) {
      sessions.values().removeIf(s -> !alive(s, now));
      if (sessions.size() >= maxSessions) {
        throw new IllegalStateException("too many open sessions");
      }
    }
    byte[] raw = new byte[32];
    RANDOM.nextBytes(raw);
    String token = "hds." + Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
    String id = hash(token);
    sessions.put(id, new Session(id, caller, now, now));
    return token;
  }

  /** The session for a token, refreshing its idle timer; empty when unknown, expired or signed out. */
  public Optional<Session> use(String token) {
    if (token == null || !token.startsWith("hds.")) return Optional.empty();
    String id = hash(token);
    Instant now = clock.instant();
    Session s = sessions.get(id);
    if (s == null) return Optional.empty();
    if (!alive(s, now)) {
      sessions.remove(id, s);
      return Optional.empty();
    }
    Session touched = new Session(s.id(), s.caller(), s.created(), now);
    sessions.replace(id, s, touched);
    return Optional.of(touched);
  }

  /** Signs a session out; true when it was live. */
  public boolean signOut(String token) {
    return token != null && sessions.remove(hash(token)) != null;
  }

  /** Signs out every session of a user (for example when the user is disabled or changes password). */
  public int signOutUser(String user) {
    int[] n = {0};
    sessions.values().removeIf(s -> {
      boolean match = s.caller().user().equals(user);
      if (match) n[0]++;
      return match;
    });
    return n[0];
  }

  public int size() {
    return sessions.size();
  }

  public static boolean looksLikeSessionToken(String token) {
    return token != null && token.startsWith("hds.");
  }

  private boolean alive(Session s, Instant now) {
    return s.lastUsed().plus(idleTtl).isAfter(now) && s.created().plus(maxLifetime).isAfter(now);
  }

  static String hash(String token) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(md.digest(token.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
