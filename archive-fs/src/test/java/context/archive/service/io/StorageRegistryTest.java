package context.archive.service.io;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.nio.file.Path;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

class StorageRegistryTest {

    private static final UUID ARCHIVE_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");

    @Test
    void registrySelectsStorageWithMostRemainingCapacity(@TempDir Path root) {
        StorageRegistry registry = registry(root, 100L, 1000L);
        StorageService smallerStorage = registry.storage(ARCHIVE_ID, "disk1");
        StorageService largerStorage = registry.storage(ARCHIVE_ID, "disk2");

        assertThat(registry.selectWriteStorages(ARCHIVE_ID, 1, 100))
                .containsExactly(largerStorage);
        assertThat(registry.selectWriteStorages(ARCHIVE_ID, 2, 100))
                .containsExactly(largerStorage, smallerStorage)
                .doesNotHaveDuplicates();
    }

    @Test
    void equalCapacityStoragesRotateDeterministically(@TempDir Path root) {
        StorageRegistry registry = registry(root, 1000L, 1000L);
        StorageService first = registry.storage(ARCHIVE_ID, "disk1");
        StorageService second = registry.storage(ARCHIVE_ID, "disk2");

        assertThat(registry.selectWriteStorages(ARCHIVE_ID, 1, 100)).containsExactly(first);
        assertThat(registry.selectWriteStorages(ARCHIVE_ID, 1, 100)).containsExactly(second);
        assertThat(registry.selectWriteStorages(ARCHIVE_ID, 1, 100)).containsExactly(first);
    }

    @Test
    void mirrorSelectionRotatesTwoDifferentStorages(@TempDir Path root) {
        StorageRegistry registry = registry(root, 1000L, 1000L);
        StorageService first = registry.storage(ARCHIVE_ID, "disk1");
        StorageService second = registry.storage(ARCHIVE_ID, "disk2");

        assertThat(registry.selectWriteStorages(ARCHIVE_ID, 2, 100))
                .containsExactly(first, second)
                .doesNotHaveDuplicates();
        assertThat(registry.selectWriteStorages(ARCHIVE_ID, 2, 100))
                .containsExactly(second, first)
                .doesNotHaveDuplicates();
    }

    @Test
    void selectionSkipsStorageWithoutEnoughCapacity(@TempDir Path root) {
        StorageRegistry registry = registry(root, 50L, 1000L);
        StorageService largerStorage = registry.storage(ARCHIVE_ID, "disk2");

        assertThat(registry.selectWriteStorages(ARCHIVE_ID, 2, 100))
                .containsExactly(largerStorage);
        assertThatIllegalStateException()
                .isThrownBy(() -> registry.selectWriteStorages(ARCHIVE_ID, 1, 1001));
    }

    @Test
    void selectionAccountsForBytesWrittenAfterRegistryCreation(@TempDir Path root) {
        StorageRegistry registry = registry(root, 1000L, 1000L);
        StorageService first = registry.storage(ARCHIVE_ID, "disk1");
        StorageService second = registry.storage(ARCHIVE_ID, "disk2");
        first.write(UUID.randomUUID(), new byte[100]);

        assertThat(registry.selectWriteStorages(ARCHIVE_ID, 1, 100)).containsExactly(second);
    }

    @Test
    void selectionSkipsCapacityProbeFailureWhenHealthyStorageRemains(@TempDir Path root) throws IOException {
        StorageRegistry registry = registry(root, 1000L, 1000L);
        breakCapacityProbe(registry.storage(ARCHIVE_ID, "disk1"));

        assertThat(registry.selectWriteStorages(ARCHIVE_ID, 2, 100))
                .containsExactly(registry.storage(ARCHIVE_ID, "disk2"));
    }

    @Test
    void selectionAggregatesCapacityProbeFailuresWhenNoCandidatesRemain(@TempDir Path root) throws IOException {
        StorageRegistry registry = registry(root, 1000L, 1000L);
        breakCapacityProbe(registry.storage(ARCHIVE_ID, "disk1"));
        breakCapacityProbe(registry.storage(ARCHIVE_ID, "disk2"));

        assertThatIllegalStateException()
                .isThrownBy(() -> registry.selectWriteStorages(ARCHIVE_ID, 1, 100))
                .withMessageContaining("disk1")
                .withMessageContaining("disk2")
                .satisfies(failure -> assertThat(failure.getSuppressed()).hasSize(2));
    }

    @Test
    void rejectsUnknownArchiveStorageAndInvalidSelectionArguments(@TempDir Path root) {
        StorageRegistry registry = registry(root, 1000L, 1000L);

        assertThatIllegalArgumentException()
                .isThrownBy(() -> registry.storage(UUID.randomUUID(), "disk1"));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> registry.storage(ARCHIVE_ID, "unknown"));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> registry.selectWriteStorages(ARCHIVE_ID, 0, 100));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> registry.selectWriteStorages(ARCHIVE_ID, 1, -1));
    }

    private static void breakCapacityProbe(StorageService storage) {
        ReflectionTestUtils.setField(storage, "root", storage.getRoot().resolve("missing"));
    }

    private static StorageRegistry registry(Path root, Long firstMaxSize, Long secondMaxSize) {
        ConfigArchive archive = new ConfigArchive();
        archive.setId(ARCHIVE_ID);
        archive.setName("main");
        archive.setMirroringEnabled(true);
        archive.getStorages().add(new Storage("disk1", root.resolve("disk1").toString(), firstMaxSize));
        archive.getStorages().add(new Storage("disk2", root.resolve("disk2").toString(), secondMaxSize));
        ArchiveConfig config = new ArchiveConfig();
        config.getArchives().add(archive);
        return new StorageRegistry(config);
    }
}
