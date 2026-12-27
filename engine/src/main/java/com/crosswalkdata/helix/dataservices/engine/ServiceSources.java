package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.pushdown.ScanRequest;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import java.io.IOException;
import org.apache.arrow.memory.BufferAllocator;

/** Starts service scans. The server plugin implements it with Tray (CWDI-492); tests use generated data. */
@FunctionalInterface
public interface ServiceSources {

  /**
   * Starts one scan of a published service. Must not block until the first batch: the engine registers every scan
   * before execution starts, and cancel must already work while a source is starting.
   */
  ServiceScan open(ServiceCatalog.Entry service, ScanRequest request, BufferAllocator allocator) throws IOException;

  /**
   * As {@link #open(ServiceCatalog.Entry, ScanRequest, BufferAllocator)}, for a query of {@code user}: the scan counts
   * as theirs in the workers' fair sharing (CWDI-492). Sources that don't share workers ignore the user.
   */
  default ServiceScan open(ServiceCatalog.Entry service, ScanRequest request, BufferAllocator allocator, String user)
      throws IOException {
    return open(service, request, allocator);
  }
}
