package context.archive.service.io;

import context.archive.model.Storage;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Stream;

@Slf4j
public class StorageService {

    private static final ConcurrentMap<Path, TargetLock> TARGET_LOCKS = new ConcurrentHashMap<>();

    @Getter
    private final Storage storage;

    private final int pathDepth;

    private final Path root;

    public StorageService(Storage storage, int pathDepth) {
        this.storage = Objects.requireNonNull(storage, "storage");
        FilePathStrategy.validatePathDepth(pathDepth);
        this.pathDepth = pathDepth;
        try {
            Path configuredRoot = Path.of(storage.getPath()).toAbsolutePath().normalize();
            Files.createDirectories(configuredRoot);
            root = configuredRoot.toRealPath();
            log.debug("Initialized storage {} at real root {} with path depth {}", storage.getName(), root, pathDepth);
        } catch (IOException | InvalidPathException e) {
            log.error("Cannot initialize storage {} at {}", storage.getName(), storage.getPath(), e);
            throw new UncheckedIOException("Cannot initialize storage " + storage.getName(), asIOException(e));
        }
    }

    public synchronized String write(UUID id, byte[] bytes) {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(bytes, "bytes");
        String relativePath = FilePathStrategy.filePath(id, pathDepth);
        Path target = resolve(relativePath);
        try {
            ensureCapacity(bytes.length);
            TargetLock targetLock = acquireTargetLock(target);
            try {
                synchronized (targetLock.monitor) {
                    if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                        log.warn("Refusing to overwrite existing storage target {} on storage {}", target, storage.getName());
                        throw new UncheckedIOException(new FileAlreadyExistsException(target.toString()));
                    }
                    createParentDirectories(target);
                    writeAtomically(target, bytes, false);
                }
                log.debug("Wrote object {} to storage {} at {}", id, storage.getName(), relativePath);
                return relativePath;
            } finally {
                releaseTargetLock(target, targetLock);
            }
        } catch (RuntimeException e) {
            log.debug("Storage write failed for object {} on storage {}", id, storage.getName(), e);
            throw e;
        }
    }

    public byte[] read(String relativePath) {
        try {
            byte[] bytes = Files.readAllBytes(resolve(relativePath));
            log.trace("Read {} bytes from storage {} at {}", bytes.length, storage.getName(), relativePath);
            return bytes;
        } catch (IOException e) {
            log.error("Cannot read {} from storage {}", relativePath, storage.getName(), e);
            throw new UncheckedIOException("Cannot read " + relativePath + " from storage " + storage.getName(), e);
        }
    }

    public File file(String relativePath) {
        return resolve(relativePath).toFile();
    }

    public Path getRoot() {
        return root;
    }

    public long usedBytes() {
        try {
            return managedBytes();
        } catch (IOException e) {
            log.error("Cannot calculate used bytes of storage {}", storage.getName(), e);
            throw new UncheckedIOException("Cannot calculate used bytes of storage " + storage.getName(), e);
        }
    }

    public synchronized OutputStream openArchiveOutputStream(UUID id) {
        Objects.requireNonNull(id, "id");
        String relativePath = FilePathStrategy.archiveFilePath(id, pathDepth);
        Path target = resolve(relativePath);
        try {
            createParentDirectories(target);
            OutputStream output = Files.newOutputStream(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            log.info("Opened ZIP output stream for bucket {} on storage {} at {}", id, storage.getName(), relativePath);
            return output;
        } catch (IOException e) {
            log.error("Cannot create archive {} in storage {}", relativePath, storage.getName(), e);
            throw new UncheckedIOException("Cannot create archive " + relativePath
                    + " in storage " + storage.getName(), e);
        }
    }

    public synchronized void replace(String relativePath, byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        Path target = resolve(relativePath);
        try {
            long previousSize = Files.size(target);
            ensureCapacity(Math.max(0L, bytes.length - previousSize));
            createParentDirectories(target);
            writeAtomically(target, bytes, true);
            log.debug("Replaced file on storage {} at {} (previous size={}, new size={})",
                    storage.getName(), relativePath, previousSize, bytes.length);
        } catch (IOException e) {
            log.error("Cannot replace {} in storage {}", relativePath, storage.getName(), e);
            throw new UncheckedIOException("Cannot replace " + relativePath + " in storage " + storage.getName(), e);
        } catch (RuntimeException e) {
            log.warn("Storage replace failed for {} on storage {}", relativePath, storage.getName(), e);
            throw e;
        }
    }

    public synchronized void delete(String relativePath) {
        try {
            boolean deleted = Files.deleteIfExists(resolve(relativePath));
            log.debug("Storage delete on {} for {}: {}", storage.getName(), relativePath, deleted ? "deleted" : "absent");
        } catch (IOException e) {
            log.error("Cannot delete {} from storage {}", relativePath, storage.getName(), e);
            throw new UncheckedIOException("Cannot delete " + relativePath + " from storage " + storage.getName(), e);
        }
    }

    public long size(String relativePath) {
        try {
            return Files.size(resolve(relativePath));
        } catch (IOException e) {
            log.error("Cannot size {} in storage {}", relativePath, storage.getName(), e);
            throw new UncheckedIOException("Cannot size " + relativePath + " in storage " + storage.getName(), e);
        }
    }

    public synchronized long remainingCapacity() {
        try {
            long usableSpace = Files.getFileStore(root).getUsableSpace();
            if (storage.getMaxSize() == null) {
                return usableSpace;
            }
            long configuredSpace = Math.max(0L, storage.getMaxSize() - managedBytes());
            return Math.min(usableSpace, configuredSpace);
        } catch (IOException e) {
            log.error("Cannot calculate capacity of storage {}", storage.getName(), e);
            throw new UncheckedIOException("Cannot calculate capacity of storage " + storage.getName(), e);
        }
    }

    private Path resolve(String relativePath) {
        if (relativePath == null || relativePath.isBlank()) {
            log.warn("Rejecting empty relative path on storage {}", storage.getName());
            throw new IllegalArgumentException("Path must be a non-empty relative path");
        }
        try {
            Path path = Path.of(relativePath);
            if (path.isAbsolute() || path.getRoot() != null) {
                log.warn("Rejecting non-relative path {} on storage {}", relativePath, storage.getName());
                throw new IllegalArgumentException("Path must be relative to storage root: " + relativePath);
            }
            Path resolved = root.resolve(path).normalize();
            if (!resolved.startsWith(root) || resolved.equals(root)) {
                log.warn("Rejecting path escaping storage root: {} on storage {}", relativePath, storage.getName());
                throw new IllegalArgumentException("Path escapes storage root: " + relativePath);
            }
            verifyExistingAncestorWithinRoot(resolved, relativePath);
            return resolved;
        } catch (InvalidPathException e) {
            log.warn("Rejecting invalid storage path {} on storage {}: {}", relativePath, storage.getName(), e.getMessage());
            throw new IllegalArgumentException("Invalid storage path: " + relativePath, e);
        }
    }

    private void verifyExistingAncestorWithinRoot(Path target, String relativePath) {
        Path existing = target;
        while (existing != null && !Files.exists(existing, LinkOption.NOFOLLOW_LINKS)) {
            existing = existing.getParent();
        }
        try {
            if (existing == null || !existing.toRealPath().startsWith(root)) {
                log.warn("Path escapes storage root through existing ancestor: {} on storage {}",
                        relativePath, storage.getName());
                throw new IllegalArgumentException("Path escapes storage root: " + relativePath);
            }
        } catch (IOException e) {
            log.error("Cannot resolve {} in storage {}", relativePath, storage.getName(), e);
            throw new UncheckedIOException("Cannot resolve " + relativePath + " in storage " + storage.getName(), e);
        }
    }

    private void createParentDirectories(Path target) {
        try {
            Files.createDirectories(target.getParent());
            if (!target.getParent().toRealPath().startsWith(root)) {
                log.warn("Parent directory escaped storage root for target {}", target);
                throw new IllegalArgumentException("Path escapes storage root: " + target);
            }
        } catch (IOException e) {
            log.error("Cannot create directory for {}", target, e);
            throw new UncheckedIOException("Cannot create directory for " + target, e);
        }
    }

    private void ensureCapacity(long additionalBytes) {
        long remaining = remainingCapacity();
        if (additionalBytes > remaining) {
            log.warn("Storage {} has insufficient capacity: additional={}, remaining={}",
                    storage.getName(), additionalBytes, remaining);
            throw new IllegalStateException("Storage " + storage.getName() + " does not have enough capacity");
        }
    }

    private long managedBytes() throws IOException {
        if (Files.notExists(root, LinkOption.NOFOLLOW_LINKS)) {
            return 0;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            return paths
                    .filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                    .mapToLong(this::fileSize)
                    .sum();
        }
    }

    private long fileSize(Path path) {
        try {
            return Files.size(path);
        } catch (IOException e) {
            log.error("Cannot size file {}", path, e);
            throw new UncheckedIOException("Cannot size " + path, e);
        }
    }

    private void writeAtomically(Path target, byte[] bytes, boolean replace) {
        Path temporary = null;
        try {
            temporary = Files.createTempFile(target.getParent(), target.getFileName() + ".tmp-", "");
            Files.write(temporary, bytes);
            move(temporary, target, replace);
        } catch (IOException | UnsupportedOperationException e) {
            log.error("Cannot write file {} on storage {}", target, storage.getName(), e);
            throw new UncheckedIOException("Cannot write " + target, asIOException(e));
        } finally {
            if (temporary != null) {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException e) {
                    log.error("Cannot delete temporary file {}", temporary, e);
                    throw new UncheckedIOException("Cannot delete temporary file " + temporary, e);
                }
            }
        }
    }

    private static TargetLock acquireTargetLock(Path target) {
        TargetLock lock = TARGET_LOCKS.compute(target, (path, existing) -> {
            TargetLock current = existing == null ? new TargetLock() : existing;
            current.users++;
            return current;
        });
        log.trace("Acquired target lock for path {}", target);
        return lock;
    }

    private static void releaseTargetLock(Path target, TargetLock lock) {
        log.trace("Releasing target lock for path {}", target);
        TARGET_LOCKS.computeIfPresent(target, (path, current) -> {
            if (current != lock) {
                return current;
            }
            current.users--;
            return current.users == 0 ? null : current;
        });
    }

    private static void move(Path source, Path target, boolean replace) throws IOException {
        try {
            if (replace) {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
            }
        } catch (AtomicMoveNotSupportedException e) {
            log.warn("ATOMIC_MOVE is not supported from {} to {}; using non-atomic fallback", source, target);
            if (replace) {
                Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.move(source, target);
            }
        }
    }

    private static IOException asIOException(Exception e) {
        return e instanceof IOException ioException ? ioException : new IOException(e);
    }

    private static final class TargetLock {

        private final Object monitor = new Object();

        private int users;
    }
}
