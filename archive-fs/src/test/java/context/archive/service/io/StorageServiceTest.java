package context.archive.service.io;

import context.archive.model.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.CopyOption;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.abort;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;

class StorageServiceTest {

    private static final byte[] CONTENT = "archive-content".getBytes(UTF_8);
    private static final byte[] OTHER_CONTENT = "other-content".getBytes(UTF_8);

    @Test
    void writeIsReadableAndUsesRelativeUuidPath(@TempDir Path root) {
        StorageService service = new StorageService(new Storage("disk", root.toString(), 1024L), 2);
        UUID id = UUID.randomUUID();
        String path = service.write(id, CONTENT);
        assertThat(service.read(path)).isEqualTo(CONTENT);
        assertThat(root.resolve(path)).exists();
        assertThat(path).isEqualTo(FilePathStrategy.filePath(id, 2));
        assertThat(Checksums.sha256(CONTENT)).hasSize(64);
    }

    @Test
    void writeDoesNotPublishThroughHardLinks(@TempDir Path root) {
        StorageService service = service(root, 1024L);
        UUID id = UUID.randomUUID();

        try (MockedStatic<Files> files = mockStatic(Files.class, CALLS_REAL_METHODS)) {
            service.write(id, CONTENT);

            files.verify(() -> Files.createLink(any(), any()), never());
        }

        assertThat(service.read(FilePathStrategy.filePath(id, 2))).isEqualTo(CONTENT);
    }

    @Test
    void sha256UsesLowercaseHexAndMatchesOnlyTheSameContent() {
        byte[] content = "abc".getBytes(UTF_8);
        String checksum = Checksums.sha256(content);

        assertThat(checksum).isEqualTo("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
        assertThat(Checksums.matches(content, checksum)).isTrue();
        assertThat(Checksums.matches(content, checksum.toUpperCase())).isTrue();
        assertThat(Checksums.matches(OTHER_CONTENT, checksum)).isFalse();
    }

    @Test
    void replaceChangesContentWithoutLeavingTemporaryFiles(@TempDir Path root) throws IOException {
        StorageService service = service(root, 1024L);
        String path = service.write(UUID.randomUUID(), CONTENT);

        service.replace(path, OTHER_CONTENT);

        assertThat(service.read(path)).isEqualTo(OTHER_CONTENT);
        assertThat(service.size(path)).isEqualTo(OTHER_CONTENT.length);
        assertThat(temporaryFiles(root)).isEmpty();
    }

    @Test
    void replaceFallsBackWhenAtomicMoveIsUnsupported(@TempDir Path root) throws IOException {
        StorageService service = service(root, 1024L);
        String path = service.write(UUID.randomUUID(), CONTENT);
        AtomicInteger atomicAttempts = new AtomicInteger();

        try (MockedStatic<Files> files = mockStatic(Files.class, CALLS_REAL_METHODS)) {
            files.when(() -> Files.move(any(Path.class), any(Path.class), any(CopyOption[].class)))
                    .thenAnswer(invocation -> {
                        boolean atomic = java.util.Arrays.stream(invocation.getArguments(), 2,
                                        invocation.getArguments().length)
                                .anyMatch(StandardCopyOption.ATOMIC_MOVE::equals);
                        if (atomic) {
                            atomicAttempts.incrementAndGet();
                            throw new AtomicMoveNotSupportedException(
                                    invocation.getArgument(0).toString(), invocation.getArgument(1).toString(),
                                    "atomic move unsupported by test");
                        }
                        return invocation.callRealMethod();
                    });

            service.replace(path, OTHER_CONTENT);
        }

        assertThat(atomicAttempts).hasValue(1);
        assertThat(service.read(path)).isEqualTo(OTHER_CONTENT);
        assertThat(temporaryFiles(root)).isEmpty();
    }

    @Test
    void rejectsRelativeTraversalAndAbsolutePaths(@TempDir Path root) throws IOException {
        Path storageRoot = root.resolve("storage");
        Path outside = root.resolve("outside.bin");
        Files.write(outside, CONTENT);
        StorageService service = service(storageRoot, 1024L);

        assertThatIllegalArgumentException().isThrownBy(() -> service.read("../outside.bin"));
        assertThatIllegalArgumentException().isThrownBy(() -> service.delete("../outside.bin"));
        assertThatIllegalArgumentException().isThrownBy(() -> service.size("../outside.bin"));
        assertThatIllegalArgumentException().isThrownBy(() -> service.replace("../outside.bin", OTHER_CONTENT));
        assertThatIllegalArgumentException().isThrownBy(() -> service.read(outside.toString()));
        assertThat(outside).hasBinaryContent(CONTENT);
    }

    @Test
    void rejectsSymlinkParentThatEscapesStorageRoot(@TempDir Path root) throws IOException {
        Path storageRoot = Files.createDirectories(root.resolve("storage"));
        Path outside = Files.createDirectories(root.resolve("outside"));
        Files.write(outside.resolve("secret.bin"), CONTENT);
        try {
            Files.createSymbolicLink(storageRoot.resolve("link"), outside);
        } catch (UnsupportedOperationException | IOException | SecurityException e) {
            abort("Symbolic links are unavailable: " + e.getMessage());
        }
        StorageService service = service(storageRoot, 1024L);

        assertThatIllegalArgumentException().isThrownBy(() -> service.read("link/secret.bin"));
        assertThatIllegalArgumentException().isThrownBy(() -> service.replace("link/secret.bin", OTHER_CONTENT));
        assertThat(outside.resolve("secret.bin")).hasBinaryContent(CONTENT);
    }

    @Test
    void failedWriteKeepsExistingFileAndCleansTemporaryFile(@TempDir Path root) throws IOException {
        StorageService service = service(root, 1024L);
        UUID id = UUID.randomUUID();
        String path = service.write(id, CONTENT);

        assertThatThrownBy(() -> service.write(id, OTHER_CONTENT))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(FileAlreadyExistsException.class);

        assertThat(service.read(path)).isEqualTo(CONTENT);
        assertThat(temporaryFiles(root)).isEmpty();
    }

    @Test
    void maxSizeAccountsForWritesReplacementAndDeletion(@TempDir Path root) {
        StorageService service = service(root, 100L);
        assertThat(service.remainingCapacity()).isEqualTo(100L);

        String path = service.write(UUID.randomUUID(), new byte[60]);
        assertThat(service.remainingCapacity()).isEqualTo(40L);
        assertThatIllegalStateException()
                .isThrownBy(() -> service.write(UUID.randomUUID(), new byte[41]));

        service.replace(path, new byte[90]);
        assertThat(service.remainingCapacity()).isEqualTo(10L);
        assertThat(service.size(path)).isEqualTo(90L);

        service.delete(path);
        assertThat(service.remainingCapacity()).isEqualTo(100L);
    }

    @Test
    void storageWithoutMaxSizeUsesOperatingSystemUsableSpace(@TempDir Path root) throws IOException {
        StorageService service = new StorageService(new Storage("disk", root.toString(), null), 2);

        assertThat(service.remainingCapacity()).isEqualTo(Files.getFileStore(root).getUsableSpace());
    }

    @Test
    void concurrentInstancesCannotOverwriteSameTarget(@TempDir Path root) throws Exception {
        CyclicBarrier afterExistenceCheck = new CyclicBarrier(2);
        StorageService first = new StorageService(storageWithCapacityBarrier("first", root, afterExistenceCheck), 2);
        StorageService second = new StorageService(storageWithCapacityBarrier("second", root, afterExistenceCheck), 2);
        UUID id = UUID.randomUUID();
        String path = FilePathStrategy.filePath(id, 2);
        List<byte[]> successfulContents = new ArrayList<>();
        List<Throwable> failures = new ArrayList<>();

        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<byte[]> firstWrite = executor.submit(() -> {
                first.write(id, CONTENT);
                return CONTENT;
            });
            Future<byte[]> secondWrite = executor.submit(() -> {
                second.write(id, OTHER_CONTENT);
                return OTHER_CONTENT;
            });
            for (Future<byte[]> write : List.of(firstWrite, secondWrite)) {
                try {
                    successfulContents.add(write.get(15, TimeUnit.SECONDS));
                } catch (ExecutionException e) {
                    failures.add(e.getCause());
                }
            }
        }

        assertThat(successfulContents).hasSize(1);
        assertThat(failures).hasSize(1);
        assertThat(failures.get(0))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(FileAlreadyExistsException.class);
        assertThat(root.resolve(path)).hasBinaryContent(successfulContents.get(0));
        assertThat(temporaryFiles(root)).isEmpty();
    }

    @Test
    void rejectsNegativePathDepth(@TempDir Path root) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new StorageService(new Storage("disk", root.toString(), 1024L), -1));
    }

    @Test
    void rejectsPathDepthAboveFifteen(@TempDir Path root) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new StorageService(new Storage("disk", root.toString(), 1024L), 16));
    }

    private static StorageService service(Path root, Long maxSize) {
        return new StorageService(new Storage("disk", root.toString(), maxSize), 2);
    }

    private static Storage storageWithCapacityBarrier(String name, Path root, CyclicBarrier barrier) {
        return new Storage(name, root.toString(), 1024L) {
            @Override
            public Long getMaxSize() {
                try {
                    barrier.await(10, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new IllegalStateException("Capacity barrier failed", e);
                }
                return super.getMaxSize();
            }
        };
    }

    private static List<Path> temporaryFiles(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            return paths.filter(path -> path.getFileName().toString().contains(".tmp-")).toList();
        }
    }
}
