package context.archive.service.io;

import context.archive.model.Storage;
import lombok.Getter;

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
        } catch (IOException | InvalidPathException e) {
            throw new UncheckedIOException("Cannot initialize storage " + storage.getName(), asIOException(e));
        }
    }

    public synchronized String write(UUID id, byte[] bytes) {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(bytes, "bytes");
        String relativePath = FilePathStrategy.filePath(id, pathDepth);
        Path target = resolve(relativePath);
        ensureCapacity(bytes.length);
        TargetLock targetLock = acquireTargetLock(target);
        try {
            synchronized (targetLock.monitor) {
                if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                    throw new UncheckedIOException(new FileAlreadyExistsException(target.toString()));
                }
                createParentDirectories(target);
                writeAtomically(target, bytes, false);
            }
            return relativePath;
        } finally {
            releaseTargetLock(target, targetLock);
        }
    }

    public byte[] read(String relativePath) {
        try {
            return Files.readAllBytes(resolve(relativePath));
        } catch (IOException e) {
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
            throw new UncheckedIOException("Cannot calculate used bytes of storage " + storage.getName(), e);
        }
    }

    public synchronized OutputStream openArchiveOutputStream(UUID id) {
        Objects.requireNonNull(id, "id");
        String relativePath = FilePathStrategy.archiveFilePath(id, pathDepth);
        Path target = resolve(relativePath);
        try {
            createParentDirectories(target);
            return Files.newOutputStream(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        } catch (IOException e) {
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
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot replace " + relativePath + " in storage " + storage.getName(), e);
        }
    }

    public synchronized void delete(String relativePath) {
        try {
            Files.deleteIfExists(resolve(relativePath));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot delete " + relativePath + " from storage " + storage.getName(), e);
        }
    }

    public long size(String relativePath) {
        try {
            return Files.size(resolve(relativePath));
        } catch (IOException e) {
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
            throw new UncheckedIOException("Cannot calculate capacity of storage " + storage.getName(), e);
        }
    }

    private Path resolve(String relativePath) {
        if (relativePath == null || relativePath.isBlank()) {
            throw new IllegalArgumentException("Path must be a non-empty relative path");
        }
        try {
            Path path = Path.of(relativePath);
            if (path.isAbsolute() || path.getRoot() != null) {
                throw new IllegalArgumentException("Path must be relative to storage root: " + relativePath);
            }
            Path resolved = root.resolve(path).normalize();
            if (!resolved.startsWith(root) || resolved.equals(root)) {
                throw new IllegalArgumentException("Path escapes storage root: " + relativePath);
            }
            verifyExistingAncestorWithinRoot(resolved, relativePath);
            return resolved;
        } catch (InvalidPathException e) {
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
                throw new IllegalArgumentException("Path escapes storage root: " + relativePath);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot resolve " + relativePath + " in storage " + storage.getName(), e);
        }
    }

    private void createParentDirectories(Path target) {
        try {
            Files.createDirectories(target.getParent());
            if (!target.getParent().toRealPath().startsWith(root)) {
                throw new IllegalArgumentException("Path escapes storage root: " + target);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot create directory for " + target, e);
        }
    }

    private void ensureCapacity(long additionalBytes) {
        if (additionalBytes > remainingCapacity()) {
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
            throw new UncheckedIOException("Cannot write " + target, asIOException(e));
        } finally {
            if (temporary != null) {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException e) {
                    throw new UncheckedIOException("Cannot delete temporary file " + temporary, e);
                }
            }
        }
    }

    private static TargetLock acquireTargetLock(Path target) {
        return TARGET_LOCKS.compute(target, (path, existing) -> {
            TargetLock lock = existing == null ? new TargetLock() : existing;
            lock.users++;
            return lock;
        });
    }

    private static void releaseTargetLock(Path target, TargetLock lock) {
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
