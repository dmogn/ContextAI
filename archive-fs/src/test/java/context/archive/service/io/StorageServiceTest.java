package context.archive.service.io;

import context.archive.model.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.abort;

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

    private static StorageService service(Path root, Long maxSize) {
        return new StorageService(new Storage("disk", root.toString(), maxSize), 2);
    }

    private static List<Path> temporaryFiles(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            return paths.filter(path -> path.getFileName().toString().contains(".tmp-")).toList();
        }
    }
}
