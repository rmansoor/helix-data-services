package com.crosswalkdata.helix.dataservices.catalog;

import java.util.List;
import java.util.Optional;

/**
 * Where {@code .hds} files live: the Helix repository in the server plugin, a folder in tests and tools. Paths are
 * repository paths such as {@code /public/sales/orders.hds}. The store only handles definition files; it has no way
 * to read a pipeline, so nothing built on it can load one.
 */
public interface DefinitionStore {

  /** A definition file and a stamp that changes whenever the file changes (version id, modification time). */
  record Stored(String path, String stamp, byte[] content) {}

  /** Paths and stamps of every definition file, without contents (cheap: used to reconcile a snapshot). */
  List<Listed> list();

  record Listed(String path, String stamp) {}

  Optional<Stored> read(String path);

  /** Writes the file; returns its new stamp. */
  String write(String path, byte[] content);

  void delete(String path);

  /** The extension of definition files. */
  String EXTENSION = ".hds";
}
