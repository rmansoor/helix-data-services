package com.crosswalkdata.helix.dataservices.catalog;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

/** A {@link DefinitionStore} over a local folder that stands for the repository root (tests, tools, dev). */
public final class FileSystemDefinitionStore implements DefinitionStore {
  private final Path root;

  public FileSystemDefinitionStore(Path root) {
    this.root = root.toAbsolutePath().normalize();
  }

  private Path file(String path) {
    if (!path.startsWith("/") || !path.endsWith(EXTENSION)) {
      throw new IllegalArgumentException("not a definition path: " + path);
    }
    Path p = root.resolve(path.substring(1)).normalize();
    if (!p.startsWith(root)) throw new IllegalArgumentException("path leaves the repository: " + path);
    return p;
  }

  private String path(Path file) {
    return "/" + root.relativize(file).toString().replace('\\', '/');
  }

  /** Time, size and a checksum: two writes in the same millisecond with the same size still differ. */
  private static String stamp(Path f) throws IOException {
    java.util.zip.CRC32 crc = new java.util.zip.CRC32();
    crc.update(Files.readAllBytes(f));
    return Files.getLastModifiedTime(f).toMillis() + ":" + Files.size(f) + ":" + Long.toHexString(crc.getValue());
  }

  @Override
  public List<Listed> list() {
    if (!Files.isDirectory(root)) return List.of();
    try (Stream<Path> s = Files.walk(root)) {
      List<Listed> out = new ArrayList<>();
      for (Path f : (Iterable<Path>) s.filter(p -> p.toString().endsWith(EXTENSION) && Files.isRegularFile(p))::iterator) {
        out.add(new Listed(path(f), stamp(f)));
      }
      return out;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public Optional<Stored> read(String path) {
    Path f = file(path);
    if (!Files.isRegularFile(f)) return Optional.empty();
    try {
      return Optional.of(new Stored(path, stamp(f), Files.readAllBytes(f)));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public String write(String path, byte[] content) {
    Path f = file(path);
    try {
      Files.createDirectories(f.getParent());
      Path tmp = Files.createTempFile(f.getParent(), ".hds", ".tmp");
      Files.write(tmp, content);
      Files.move(tmp, f, java.nio.file.StandardCopyOption.REPLACE_EXISTING,
          java.nio.file.StandardCopyOption.ATOMIC_MOVE);
      return stamp(f);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public void delete(String path) {
    try {
      Files.deleteIfExists(file(path));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
