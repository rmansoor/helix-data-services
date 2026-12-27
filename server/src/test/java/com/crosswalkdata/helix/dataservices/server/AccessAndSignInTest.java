package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.crosswalkdata.helix.dataservices.catalog.PipelineField;
import com.crosswalkdata.helix.dataservices.catalog.PipelineField.PipelineFieldType;
import com.crosswalkdata.helix.dataservices.catalog.ProjectList;
import com.crosswalkdata.helix.dataservices.catalog.Publisher;
import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.flight.Caller;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Who may sign in to the Flight SQL endpoint, and which services each user sees (CWDI-498 rules, on the server). */
class AccessAndSignInTest {

  @TempDir Path dir;
  FakeServer server;
  ServiceCatalog catalog;
  MutableClock clock;
  PlatformAccess access;
  PlatformSignIn signIn;

  static final class MutableClock extends Clock {
    Instant now = Instant.parse("2026-12-27T10:00:00Z");

    @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
    @Override public Clock withZone(java.time.ZoneId zone) { return this; }
    @Override public Instant instant() { return now; }
  }

  @BeforeEach
  void setUp() {
    server = new FakeServer(dir.resolve("plugin"), dir.resolve("repo"));
    RepositoryDefinitionStore store = new RepositoryDefinitionStore(server.repository(), server);
    catalog = new ServiceCatalog(store, new ProjectList(List.of("sales")));
    catalog.build();
    Publisher publisher = new Publisher(server.files, catalog, Clock.systemUTC());
    publish(publisher, "orders", "/public/sales/orders.hpl");
    publish(publisher, "targets", "/home/ann/targets.hpl");
    catalog.refresh();
    clock = new MutableClock();
    access = new PlatformAccess(server, catalog, Duration.ofSeconds(60), clock);
    signIn = new PlatformSignIn(server, access);

    server.passwords.put("ann", "ann-password");
    server.passwords.put("bob", "bob-password");
    server.passwords.put("eve", "eve-password");
    server.permissions.put("ann", Set.of(PlatformAccess.QUERY));
    server.permissions.put("bob", Set.of(PlatformAccess.QUERY));
    server.readable.put("ann", Set.of("/public/sales/orders.hds", "/home/ann/targets.hds"));
    server.readable.put("bob", Set.of("/public/sales/orders.hds"));
    server.readable.put("eve", Set.of("/public/sales/orders.hds"));
  }

  static void publish(Publisher p, String name, String pipeline) {
    p.publish(new Publisher.Request("sales", name, null, pipeline, "1", "Output",
        List.of(new PipelineField("id", PipelineFieldType.INTEGER, 9, 0, true)), Map.of(), List.of(), List.of(), null,
        "admin"));
  }

  List<String> visible(Caller c) {
    return catalog.list(null, null, c.context().visible()).stream().map(e -> e.definition().name()).sorted().toList();
  }

  @Test
  void aUserSeesTheServicesWhoseDefinitionFileTheyMayRead() {
    Caller ann = signIn.password("ann", "ann-password", "10.0.0.5").orElseThrow();
    Caller bob = signIn.password("bob", "bob-password", "10.0.0.6").orElseThrow();
    assertEquals(List.of("orders", "targets"), visible(ann));
    assertEquals(List.of("orders"), visible(bob));
    // a different visibility key per user, so the plan cache never mixes them
    assertFalse(ann.context().visibilityKey().equals(bob.context().visibilityKey()));
  }

  @Test
  void noPermissionNoWrongPasswordNoScopedToken() {
    assertTrue(signIn.password("eve", "eve-password", "10.0.0.7").isEmpty()); // no "Query data services"
    assertTrue(signIn.password("ann", "wrong", "10.0.0.5").isEmpty());
    assertTrue(signIn.password("ann", "", "10.0.0.5").isEmpty());
    assertTrue(signIn.password(null, "x", "10.0.0.5").isEmpty());

    server.tokens.put("ann", "hlx_ann_full");
    server.tokens.put("bob", "hlx_bob_scoped");
    server.scopedTokens.add("hlx_bob_scoped");
    assertEquals("ann", signIn.apiToken("hlx_ann_full", "10.0.0.5").orElseThrow().user());
    assertTrue(signIn.apiToken("hlx_bob_scoped", "10.0.0.6").isEmpty());
    assertTrue(signIn.apiToken("hlx_nobody", "10.0.0.6").isEmpty());
  }

  @Test
  void checksAreKeptAMinuteAndRedoneWhenTheCatalogChanges() throws Exception {
    Caller bob = signIn.password("bob", "bob-password", "10.0.0.6").orElseThrow();
    int checks = server.asUserCalls.get();
    assertEquals(List.of("orders"), visible(bob));
    assertEquals(checks, server.asUserCalls.get()); // from the cache

    // bob is given the file: seen after the cache time
    server.readable.put("bob", Set.of("/public/sales/orders.hds", "/home/ann/targets.hds"));
    assertEquals(List.of("orders"), visible(bob));
    clock.now = clock.now.plusSeconds(61);
    assertEquals(List.of("orders", "targets"), visible(bob));

    // the permission is taken away: the next check refuses everything
    server.permissions.put("bob", Set.of());
    clock.now = clock.now.plusSeconds(61);
    assertEquals(List.of(), visible(bob));
    assertTrue(signIn.password("bob", "bob-password", "10.0.0.6").isEmpty());
  }

  @Test
  void aFailedCheckShowsNothing() {
    server.failChecks = true;
    assertTrue(signIn.password("ann", "ann-password", "10.0.0.5").isEmpty());
    assertFalse(access.visible("ann", catalog.list(null, null, e -> true).get(0)));
  }
}
