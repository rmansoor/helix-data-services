package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** The start waits while the server isn't ready, and gives up at once on anything else. */
class DataServicesLifecycleTest {

  /** Stands in for the platform's exception of the same simple name. */
  static class UnifiedRepositoryAccessDeniedException extends RuntimeException {
    UnifiedRepositoryAccessDeniedException(String m, Throwable cause) {
      super(m, cause);
    }
  }

  @Test
  void aRepositoryNotUpOrRefusingTheSystemUserWhileStartingIsWaitedFor() {
    assertTrue(DataServicesLifecycle.notReadyYet(new IllegalStateException("the repository is not available")));
    // seen on a server built from helix-rebrand: the repository's method security refuses the system user until the
    // platform has started
    assertTrue(DataServicesLifecycle.notReadyYet(new UnifiedRepositoryAccessDeniedException(
        "access denied while getting tree rooted at path \"/\"", new RuntimeException("Access Denied"))));
    assertTrue(DataServicesLifecycle.notReadyYet(new RuntimeException("wrapped",
        new UnifiedRepositoryAccessDeniedException("access denied", null))));
  }

  @Test
  void otherFailuresAreNotRetried() {
    assertFalse(DataServicesLifecycle.notReadyYet(new IllegalArgumentException("tray.url must be an http(s) URL")));
    assertFalse(DataServicesLifecycle.notReadyYet(new RuntimeException("port 7791 is in use")));
  }
}
