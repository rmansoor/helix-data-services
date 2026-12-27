package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RepositoryDefinitionStoreTest {

  @TempDir Path dir;

  @Test
  void onlyDefinitionFilesOutsideEtc() {
    assertTrue(RepositoryDefinitionStore.isDefinition("/public/sales/orders.hds"));
    assertTrue(RepositoryDefinitionStore.isDefinition("/home/ann/Orders.HDS"));
    assertFalse(RepositoryDefinitionStore.isDefinition("/etc/helix-sso/tokens/x.hds"));
    assertFalse(RepositoryDefinitionStore.isDefinition("/public/../etc/x.hds"));
    assertFalse(RepositoryDefinitionStore.isDefinition("public/x.hds"));
    assertFalse(RepositoryDefinitionStore.isDefinition("/public/orders.ktr"));
    assertFalse(RepositoryDefinitionStore.isDefinition(null));
  }

  @Test
  void everyCallRunsAsTheSystemUser() throws Exception {
    FakeServer server = new FakeServer(dir.resolve("plugin"), dir.resolve("repo"));
    RepositoryDefinitionStore store = new RepositoryDefinitionStore(server.repository(), server);
    store.write("/public/a.hds", "{}".getBytes(StandardCharsets.UTF_8));
    Files.createDirectories(dir.resolve("repo/etc"));
    Files.writeString(dir.resolve("repo/etc/hidden.hds"), "{}");
    Files.writeString(dir.resolve("repo/public/b.txt"), "x");
    assertEquals(java.util.List.of("/public/a.hds"), store.list().stream().map(l -> l.path()).toList());
    assertEquals("{}", new String(store.read("/public/a.hds").orElseThrow().content(), StandardCharsets.UTF_8));
    assertTrue(store.read("/public/b.txt").isEmpty());
    assertThrows(IllegalArgumentException.class, () -> store.write("/etc/x.hds", new byte[0]));
    store.delete("/public/a.hds");
    assertTrue(store.list().isEmpty());
    assertEquals(5, server.asSystemCalls.get());
  }
}
