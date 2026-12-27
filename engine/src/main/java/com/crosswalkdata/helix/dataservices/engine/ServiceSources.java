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
}
