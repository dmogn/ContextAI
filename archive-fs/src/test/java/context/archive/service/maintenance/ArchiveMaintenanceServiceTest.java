package context.archive.service.maintenance;

import context.archive.config.ArchiveConfig;
import context.archive.config.ArchiveFsLifecycleConfiguration;
import context.archive.config.ConfigArchive;
import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.BucketState;
import context.archive.model.LocationId;
import context.archive.model.LocationState;
import context.archive.model.MaintenanceLogEntity;
import context.archive.model.MaintenanceStatus;
import context.archive.model.Media;
import context.archive.model.MediaEntity;
import context.archive.model.MediaLocationEntity;
import context.archive.model.MediaType;
import context.archive.model.Storage;
import context.archive.model.StorageMode;
import context.archive.repository.BucketLocationRepository;
import context.archive.repository.BucketRepository;
import context.archive.repository.MaintenanceLogRepository;
import context.archive.repository.MediaLocationRepository;
import context.archive.repository.MediaRepository;
import context.archive.service.ArchiveLockManager;
import context.archive.service.FSMediaServiceImpl;
import context.archive.service.MediaMapper;
import context.archive.service.ReplicaManager;
import context.archive.service.bucket.ActiveBucketManager;
import context.archive.service.io.Checksums;
import context.archive.service.io.FilePathStrategy;
import context.archive.service.io.StorageRegistry;
import context.archive.service.io.StorageService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.context.annotation.Import;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.data.util.Pair;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.flyway.enabled=true",
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.datasource.url=jdbc:h2:mem:archive_maintenance;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
})
@ContextConfiguration(classes = ArchiveMaintenanceServiceTest.JpaTestConfiguration.class)
@Import({ArchiveConfig.class, ArchiveFsLifecycleConfiguration.class, ArchiveLockManager.class, MediaMapper.class,
        ReplicaManager.class, ActiveBucketManager.class, FSMediaServiceImpl.class,
        MaintenanceLogger.class, ArchiveMaintenanceService.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class ArchiveMaintenanceServiceTest {

    private static final UUID ARCHIVE_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private static final UUID OTHER_ARCHIVE_ID = UUID.fromString("66666666-7777-8888-9999-000000000000");
    private static final byte[] CONTENT = "archive-content".getBytes(UTF_8);
    private static final byte[] ORPHAN = "orphan".getBytes(UTF_8);
    private static final byte[] KEEP = "keep".getBytes(UTF_8);

    @TempDir
    private Path root;

    @Autowired
    private ArchiveConfig archiveConfig;
    @Autowired
    private MediaRepository mediaRepository;
    @Autowired
    private MediaLocationRepository mediaLocationRepository;
    @Autowired
    private BucketRepository bucketRepository;
    @Autowired
    private BucketLocationRepository bucketLocationRepository;
    @Autowired
    private MaintenanceLogRepository logRepository;
    @Autowired
    private ActiveBucketManager activeBucketManager;
    @Autowired
    private ArchiveMaintenanceService maintenance;
    @Autowired
    private FSMediaServiceImpl mediaService;

    @MockitoBean
    private StorageRegistry storageRegistry;

    private StorageService disk1;
    private StorageService disk2;
    private StorageService disk3;

    @BeforeEach
    void setUp() {
        activeBucketManager.closeAll();
        logRepository.deleteAll();
        mediaLocationRepository.deleteAll();
        bucketLocationRepository.deleteAll();
        mediaRepository.deleteAll();
        bucketRepository.deleteAll();
        archiveConfig.getArchives().clear();
        archiveConfig.setPathDepth(2);
        archiveConfig.setVerifyChecksum(true);
        archiveConfig.setRebalanceTargetFillRatio(0.8);

        disk1 = new StorageService(storage("disk1", null), archiveConfig.getPathDepth());
        disk2 = new StorageService(storage("disk2", null), archiveConfig.getPathDepth());
        disk3 = new StorageService(storage("disk3", null), archiveConfig.getPathDepth());
        ConfigArchive archive = new ConfigArchive();
        archive.setId(ARCHIVE_ID);
        archive.setName("main");
        archive.setMirroringEnabled(true);
        archive.getStorages().addAll(List.of(disk1.getStorage(), disk2.getStorage(), disk3.getStorage()));
        archiveConfig.getArchives().add(archive);
        lenient().when(storageRegistry.storage(eq(ARCHIVE_ID), anyString())).thenAnswer(invocation ->
                switch (invocation.getArgument(1, String.class)) {
                    case "disk1" -> disk1;
                    case "disk2" -> disk2;
                    case "disk3" -> disk3;
                    default -> throw new IllegalArgumentException("Unknown test storage");
                });
        lenient().when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), anyInt(), anyLong()))
                .thenAnswer(invocation -> invocation.getArgument(1, Integer.class) == 1
                        ? List.of(disk1) : List.of(disk1, disk2));
    }

    @Test
    void inventoryDeletesOnlyManagedOrphansAndLogsOperation() throws IOException {
        UUID orphanUuid = UUID.randomUUID();
        Path storageRoot = root.resolve("disk1");
        Files.write(storageRoot.resolve(FilePathStrategy.entryName(orphanUuid) + ".bin"), ORPHAN);
        Files.write(storageRoot.resolve(FilePathStrategy.entryName(UUID.randomUUID()) + ".zip.tmp-123"), ORPHAN);
        Files.write(storageRoot.resolve("notes.txt"), KEEP);

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(false, false, false, true, false));

        assertThat(report.deleted()).isEqualTo(2);
        assertThat(report.skipped()).isEqualTo(1);
        assertThat(storageRoot.resolve("notes.txt")).exists();
        assertThat(logRepository.findAll()).singleElement().satisfies(log -> {
            assertThat(log.getStatus()).isEqualTo(MaintenanceStatus.SUCCEEDED);
            assertThat(log.getStartedAt()).isNotNull();
            assertThat(log.getFinishedAt()).isNotNull();
            assertThat(log.getReport()).contains("deleted=2");
        });
    }

    @Test
    void destructiveInventoryDoesNotScanAnotherArchiveRoot() throws IOException {
        StorageService otherDisk = new StorageService(storage("other-disk", null), archiveConfig.getPathDepth());
        ConfigArchive other = new ConfigArchive();
        other.setId(OTHER_ARCHIVE_ID);
        other.setName("other");
        other.getStorages().add(otherDisk.getStorage());
        archiveConfig.getArchives().add(other);
        lenient().when(storageRegistry.storage(OTHER_ARCHIVE_ID, "other-disk")).thenReturn(otherDisk);
        Path otherArchiveOrphan = otherDisk.getRoot().resolve(FilePathStrategy.entryName(UUID.randomUUID()) + ".bin");
        Files.write(otherArchiveOrphan, ORPHAN);
        Path ownOrphan = disk1.getRoot().resolve(FilePathStrategy.entryName(UUID.randomUUID()) + ".bin");
        Files.write(ownOrphan, ORPHAN);

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(false, false, false, true, false));

        assertThat(report.deleted()).isOne();
        assertThat(ownOrphan).doesNotExist();
        assertThat(otherArchiveOrphan).exists();
    }

    @Test
    void zipEntryOrphanRequiresOpenArchivesAndDeleteOrphans() throws IOException {
        UUID bucketId = UUID.randomUUID();
        UUID mediaId = UUID.randomUUID();
        UUID orphanId = UUID.randomUUID();
        BucketLocationEntity location = saveBucket(bucketId, mediaId, disk1, CONTENT, orphanId, ORPHAN);

        maintenance.inventory(ARCHIVE_ID, new InventoryOptions(false, false, false, true, false));
        assertThat(zipEntries(location)).contains(FilePathStrategy.entryName(orphanId));

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(true, false, false, true, false));

        assertThat(report.updated()).isEqualTo(1);
        assertThat(report.skipped()).isZero();
        assertThat(zipEntries(location)).containsExactly(FilePathStrategy.entryName(mediaId));
        assertThat(bucketLocationRepository.findById(location.getId())).get()
                .extracting(BucketLocationEntity::getPhysicalEntryCount).isEqualTo(1L);
        try (ZipFile zip = new ZipFile(disk1.file(location.getFilePath()))) {
            assertThat(zip.getInputStream(zip.getEntry(FilePathStrategy.entryName(mediaId))).readAllBytes())
                    .isEqualTo(CONTENT);
        }
    }

    @Test
    void checksumMarksReplicaCorrupt() throws IOException {
        MediaEntity media = saveFileMedia(UUID.randomUUID(), CONTENT, disk1);
        MediaLocationEntity location = mediaLocationRepository
                .findById(new LocationId(media.getId(), "disk1")).orElseThrow();
        Files.write(disk1.file(location.getFilePath()).toPath(), ORPHAN);

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(false, false, true, false, false));

        assertThat(report.errors()).singleElement().satisfies(error ->
                assertThat(error.message()).contains("Checksum mismatch"));
        assertThat(mediaLocationRepository.findById(location.getId())).get()
                .extracting(MediaLocationEntity::getState).isEqualTo(LocationState.CORRUPT);
        assertThat(logRepository.findAll()).singleElement()
                .extracting(MaintenanceLogEntity::getStatus).isEqualTo(MaintenanceStatus.FAILED);
    }

    @Test
    void repairCopiesHealthyReplicaBeforeMakingLocationAvailable() {
        UUID mediaId = UUID.randomUUID();
        saveFileMedia(mediaId, CONTENT, disk1);
        saveFileMedia(mediaId, CONTENT, disk2);
        MediaLocationEntity missing = mediaLocationRepository
                .findById(new LocationId(mediaId, "disk2")).orElseThrow();
        disk2.delete(missing.getFilePath());
        missing.setState(LocationState.MISSING);
        mediaLocationRepository.save(missing);

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(false, false, false, false, true));

        assertThat(report.repaired()).isEqualTo(1);
        assertThat(report.errors()).isEmpty();
        assertThat(logRepository.findAll()).singleElement()
                .extracting(MaintenanceLogEntity::getStatus).isEqualTo(MaintenanceStatus.SUCCEEDED);
        MediaLocationEntity repaired = mediaLocationRepository.findById(missing.getId()).orElseThrow();
        assertThat(repaired.getState()).isEqualTo(LocationState.AVAILABLE);
        assertThat(disk2.read(repaired.getFilePath())).isEqualTo(CONTENT);
    }

    @Test
    void rewritePreservesBytesAndPath() {
        MediaEntity media = saveFileMedia(UUID.randomUUID(), CONTENT, disk1);
        MediaLocationEntity before = mediaLocationRepository
                .findById(new LocationId(media.getId(), "disk1")).orElseThrow();

        MaintenanceReport report = maintenance.rewrite(ARCHIVE_ID);

        MediaLocationEntity after = mediaLocationRepository.findById(before.getId()).orElseThrow();
        assertThat(report.updated()).isEqualTo(1);
        assertThat(report.errors()).isEmpty();
        assertThat(after.getFilePath()).isEqualTo(before.getFilePath());
        assertThat(disk1.read(after.getFilePath())).isEqualTo(CONTENT);
    }

    @Test
    void rebalanceMovesOnlyFullStorageAndPreservesDistinctMirrorReplicas() {
        UUID movedId = UUID.randomUUID();
        saveFileMedia(movedId, CONTENT, disk1);
        saveFileMedia(movedId, CONTENT, disk2);
        UUID untouchedId = UUID.randomUUID();
        saveFileMedia(untouchedId, CONTENT, disk2);
        disk1.getStorage().setMaxSize((long) CONTENT.length);
        disk2.getStorage().setMaxSize(1_000L);

        MaintenanceReport report = maintenance.rebalance(ARCHIVE_ID);

        assertThat(report.updated()).isEqualTo(1);
        assertThat(report.errors()).isEmpty();
        assertThat(mediaLocationRepository.findById(new LocationId(movedId, "disk1"))).isEmpty();
        assertThat(mediaLocationRepository.findById(new LocationId(movedId, "disk2"))).isPresent();
        MediaLocationEntity moved = mediaLocationRepository.findById(new LocationId(movedId, "disk3")).orElseThrow();
        assertThat(disk3.read(moved.getFilePath())).isEqualTo(CONTENT);
        assertThat(mediaLocationRepository.findById(new LocationId(untouchedId, "disk2"))).isPresent();
        assertThat(mediaLocationRepository.findById(new LocationId(untouchedId, "disk3"))).isEmpty();
    }

    @Test
    void repairRejectsCorruptSourceAndMarksItCorrupt() throws IOException {
        UUID mediaId = UUID.randomUUID();
        saveFileMedia(mediaId, CONTENT, disk1);
        saveFileMedia(mediaId, CONTENT, disk2);
        MediaLocationEntity source = mediaLocationRepository
                .findById(new LocationId(mediaId, "disk1")).orElseThrow();
        MediaLocationEntity target = mediaLocationRepository
                .findById(new LocationId(mediaId, "disk2")).orElseThrow();
        Files.write(disk1.file(source.getFilePath()).toPath(), ORPHAN);
        disk2.delete(target.getFilePath());
        target.setState(LocationState.MISSING);
        mediaLocationRepository.save(target);

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(false, false, false, false, true));

        assertThat(report.repaired()).isZero();
        assertThat(report.errors()).isNotEmpty();
        assertThat(mediaLocationRepository.findById(source.getId())).get()
                .extracting(MediaLocationEntity::getState).isEqualTo(LocationState.CORRUPT);
        assertThat(mediaLocationRepository.findById(target.getId())).get()
                .extracting(MediaLocationEntity::getState).isEqualTo(LocationState.MISSING);
    }

    @Test
    void repairCopiesHealthyZipReplicaAndLogsSuccess() throws IOException {
        UUID bucketId = UUID.randomUUID();
        BucketLocationEntity source = saveBucket(bucketId, UUID.randomUUID(), disk1, CONTENT,
                UUID.randomUUID(), ORPHAN);
        addMissingBucketReplica(source, disk2);

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(true, false, true, false, true));

        assertThat(report.repaired()).isEqualTo(1);
        assertThat(report.errors()).isEmpty();
        BucketLocationEntity repaired = bucketLocationRepository
                .findById(new LocationId(bucketId, "disk2")).orElseThrow();
        assertThat(repaired.getState()).isEqualTo(LocationState.AVAILABLE);
        assertThat(repaired.getPhysicalEntryCount()).isEqualTo(2L);
        try (ZipFile zip = new ZipFile(disk2.file(repaired.getFilePath()))) {
            assertThat(zip.size()).isEqualTo(2);
        }
        assertThat(logRepository.findAll()).singleElement()
                .extracting(MaintenanceLogEntity::getStatus).isEqualTo(MaintenanceStatus.SUCCEEDED);
    }

    @Test
    void rewriteClosesActiveBucketAndPreservesZipContent() {
        Media media = Media.builder().type(MediaType.COMPLEX).build();
        mediaService.saveContent(ARCHIVE_ID, media, CONTENT);
        UUID bucketId = mediaRepository.findById(media.getId()).orElseThrow().getBucketId();
        assertThat(activeBucketManager.hasOpenStreams(bucketId)).isTrue();

        MaintenanceReport report = maintenance.rewrite(ARCHIVE_ID);

        assertThat(report.updated()).isEqualTo(2);
        assertThat(report.errors()).isEmpty();
        assertThat(activeBucketManager.hasOpenStreams(bucketId)).isFalse();
        assertThat(bucketRepository.findById(bucketId)).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
        assertThat(mediaService.getContent(media.getId())).isEqualTo(CONTENT);
    }

    @Test
    void maintenanceWaitsForBucketIteratorToClose() throws Exception {
        Media media = Media.builder().type(MediaType.COMPLEX).build();
        mediaService.saveContent(ARCHIVE_ID, media, CONTENT);
        Iterator<Pair<Media, byte[]>> iterator = mediaService.mediaIteratorInNaturalOrder(
                mediaService.getMediaChannel(media).orElseThrow());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch started = new CountDownLatch(1);
        try {
            Future<MaintenanceReport> pending = executor.submit(() -> {
                started.countDown();
                return maintenance.rewrite(ARCHIVE_ID);
            });
            assertThat(started.await(5, SECONDS)).isTrue();
            assertThatThrownBy(() -> pending.get(200, MILLISECONDS)).isInstanceOf(TimeoutException.class);

            ((Closeable) iterator).close();

            assertThat(pending.get(30, SECONDS).errors()).isEmpty();
        } finally {
            ((Closeable) iterator).close();
            executor.shutdownNow();
        }
    }

    @Test
    void sameThreadMaintenanceIsRejectedUntilBucketIteratorCloses() throws Exception {
        Media media = Media.builder().type(MediaType.COMPLEX).build();
        mediaService.saveContent(ARCHIVE_ID, media, CONTENT);
        UUID bucketId = mediaRepository.findById(media.getId()).orElseThrow().getBucketId();
        Iterator<Pair<Media, byte[]>> iterator = mediaService.mediaIteratorInNaturalOrder(
                mediaService.getMediaChannel(media).orElseThrow());
        BucketLocationEntity source = bucketLocationRepository
                .findById(new LocationId(bucketId, "disk1")).orElseThrow();
        disk1.getStorage().setMaxSize(Files.size(disk1.file(source.getFilePath()).toPath()));
        try {
            assertThatThrownBy(() -> maintenance.rewrite(ARCHIVE_ID))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("open bucket iterator");
            assertThatThrownBy(() -> maintenance.rebalance(ARCHIVE_ID))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("open bucket iterator");
            assertThat(logRepository.count()).isZero();
            assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk3"))).isEmpty();

            assertThat(iterator.next().getSecond()).isEqualTo(CONTENT);
            ((Closeable) iterator).close();
        } finally {
            ((Closeable) iterator).close();
        }

        assertThat(maintenance.rewrite(ARCHIVE_ID).errors()).isEmpty();
        assertThat(maintenance.rebalance(ARCHIVE_ID).errors()).isEmpty();
        assertThat(logRepository.count()).isEqualTo(2);
    }

    @Test
    void rebalanceSkipsFailedDestinationCapacityProbeAndReportsIt() {
        UUID movedId = UUID.randomUUID();
        saveFileMedia(movedId, CONTENT, disk1);
        disk1.getStorage().setMaxSize((long) CONTENT.length);
        disk2 = new StorageService(disk2.getStorage(), archiveConfig.getPathDepth()) {
            @Override
            public synchronized long remainingCapacity() {
                throw new java.io.UncheckedIOException(new IOException("Injected capacity probe failure"));
            }
        };

        MaintenanceReport report = maintenance.rebalance(ARCHIVE_ID);

        assertThat(report.updated()).isOne();
        assertThat(report.skipped()).isOne();
        assertThat(report.errors()).singleElement().satisfies(error -> {
            assertThat(error.objectId()).isEqualTo(movedId);
            assertThat(error.storageName()).isEqualTo("disk2");
            assertThat(error.message()).contains("capacity probe failure");
        });
        assertThat(mediaLocationRepository.findById(new LocationId(movedId, "disk3"))).isPresent();
        assertThat(mediaLocationRepository.findById(new LocationId(movedId, "disk1"))).isEmpty();
    }

    @Test
    void rebalanceMovesWholeBucketReplica() throws IOException {
        UUID bucketId = UUID.randomUUID();
        BucketLocationEntity source = saveBucket(bucketId, UUID.randomUUID(), disk1, CONTENT,
                UUID.randomUUID(), ORPHAN);
        copyBucketReplica(source, disk2);
        disk1.getStorage().setMaxSize(Files.size(disk1.file(source.getFilePath()).toPath()));

        MaintenanceReport report = maintenance.rebalance(ARCHIVE_ID);

        assertThat(report.updated()).isEqualTo(1);
        assertThat(report.errors()).isEmpty();
        assertThat(bucketLocationRepository.findById(source.getId())).isEmpty();
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk2"))).isPresent();
        BucketLocationEntity moved = bucketLocationRepository
                .findById(new LocationId(bucketId, "disk3")).orElseThrow();
        assertThat(moved.getFilePath()).isEqualTo(source.getFilePath());
        assertThat(moved.getPhysicalEntryCount()).isEqualTo(2L);
        assertThat(Files.exists(disk1.file(source.getFilePath()).toPath())).isFalse();
        try (ZipFile zip = new ZipFile(disk3.file(moved.getFilePath()))) {
            assertThat(zip.size()).isEqualTo(2);
        }
    }

    @Test
    void inventoryAdoptsStandaloneActualPathAndRetainsDeterministicDuplicate() throws IOException {
        UUID mediaId = UUID.randomUUID();
        saveFileMedia(mediaId, CONTENT, disk1);
        MediaLocationEntity location = mediaLocationRepository
                .findById(new LocationId(mediaId, "disk1")).orElseThrow();
        Path stale = disk1.file(location.getFilePath()).toPath();
        String fileName = FilePathStrategy.entryName(mediaId) + ".bin";
        Path selected = disk1.getRoot().resolve("restored/a").resolve(fileName);
        Path duplicate = disk1.getRoot().resolve("restored/z").resolve(fileName);
        Files.createDirectories(selected.getParent());
        Files.createDirectories(duplicate.getParent());
        Files.move(stale, duplicate);
        Files.copy(duplicate, selected);
        location.setState(LocationState.MISSING);
        mediaLocationRepository.saveAndFlush(location);

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(false, false, true, true, false));

        MediaLocationEntity restored = mediaLocationRepository
                .findById(new LocationId(mediaId, "disk1")).orElseThrow();
        assertThat(restored.getFilePath()).isEqualTo(disk1.getRoot().relativize(selected).toString()
                .replace('\\', '/'));
        assertThat(restored.getState()).isEqualTo(LocationState.AVAILABLE);
        assertThat(selected).exists();
        assertThat(duplicate).exists();
        assertThat(Files.readAllBytes(duplicate)).isEqualTo(CONTENT);
        assertThat(report.deleted()).isZero();
        assertThat(report.skipped()).isOne();
        assertThat(mediaService.getContent(mediaId)).isEqualTo(CONTENT);
    }

    @Test
    void inventoryRetainsHealthyDuplicateWhenSelectedReplicaIsCorrupt() throws IOException {
        UUID mediaId = UUID.randomUUID();
        saveFileMedia(mediaId, CONTENT, disk1);
        MediaLocationEntity location = mediaLocationRepository
                .findById(new LocationId(mediaId, "disk1")).orElseThrow();
        Path stale = disk1.file(location.getFilePath()).toPath();
        String fileName = FilePathStrategy.entryName(mediaId) + ".bin";
        Path selected = disk1.getRoot().resolve("restored/a").resolve(fileName);
        Path duplicate = disk1.getRoot().resolve("restored/z").resolve(fileName);
        Files.createDirectories(selected.getParent());
        Files.createDirectories(duplicate.getParent());
        Files.move(stale, duplicate);
        Files.copy(duplicate, selected);
        Files.write(selected, ORPHAN);

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(false, false, true, true, false));

        MediaLocationEntity corrupt = mediaLocationRepository
                .findById(new LocationId(mediaId, "disk1")).orElseThrow();
        assertThat(corrupt.getState()).isEqualTo(LocationState.CORRUPT);
        assertThat(corrupt.getFilePath()).isEqualTo(disk1.getRoot().relativize(selected).toString()
                .replace('\\', '/'));
        assertThat(duplicate).exists();
        assertThat(Files.readAllBytes(duplicate)).isEqualTo(CONTENT);
        assertThat(report.deleted()).isZero();
        assertThat(report.skipped()).isOne();

        Files.delete(selected);
        MaintenanceReport adopted = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(false, false, true, true, false));

        MediaLocationEntity restored = mediaLocationRepository
                .findById(new LocationId(mediaId, "disk1")).orElseThrow();
        assertThat(restored.getState()).isEqualTo(LocationState.AVAILABLE);
        assertThat(restored.getFilePath()).isEqualTo(disk1.getRoot().relativize(duplicate).toString()
                .replace('\\', '/'));
        assertThat(adopted.deleted()).isZero();
        assertThat(mediaService.getContent(mediaId)).isEqualTo(CONTENT);
    }

    @Test
    void inventoryRecreatesBucketLocationAtActualPathWithoutDeletingIt() throws IOException {
        UUID bucketId = UUID.randomUUID();
        UUID mediaId = UUID.randomUUID();
        BucketLocationEntity staleLocation = saveBucket(bucketId, mediaId, disk1, CONTENT,
                UUID.randomUUID(), ORPHAN);
        Path stale = disk1.file(staleLocation.getFilePath()).toPath();
        Path actual = disk1.getRoot().resolve("restored/buckets")
                .resolve(FilePathStrategy.entryName(bucketId) + ".zip");
        Files.createDirectories(actual.getParent());
        Files.move(stale, actual);
        bucketLocationRepository.delete(staleLocation);
        bucketLocationRepository.flush();

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(true, false, true, true, false));

        BucketLocationEntity restored = bucketLocationRepository
                .findById(new LocationId(bucketId, "disk1")).orElseThrow();
        assertThat(restored.getFilePath()).isEqualTo(disk1.getRoot().relativize(actual).toString()
                .replace('\\', '/'));
        assertThat(restored.getState()).isEqualTo(LocationState.AVAILABLE);
        assertThat(actual).exists();
        assertThat(report.deleted()).isZero();
        assertThat(zipEntries(restored)).containsExactly(FilePathStrategy.entryName(mediaId));
    }

    @Test
    void missingReplicaErrorsAreReturnedAndLogged() {
        MediaEntity media = saveFileMedia(UUID.randomUUID(), CONTENT, disk1);
        MediaLocationEntity location = mediaLocationRepository
                .findById(new LocationId(media.getId(), "disk1")).orElseThrow();
        disk1.delete(location.getFilePath());

        MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
                new InventoryOptions(false, true, false, false, false));

        assertThat(report.errors()).singleElement().satisfies(error -> {
            assertThat(error.objectId()).isEqualTo(media.getId());
            assertThat(error.storageName()).isEqualTo("disk1");
            assertThat(error.message()).contains("does not exist");
        });
        assertThat(mediaLocationRepository.findById(location.getId())).get()
                .extracting(MediaLocationEntity::getState).isEqualTo(LocationState.MISSING);
        assertThat(logRepository.findAll()).singleElement().satisfies(log -> {
            assertThat(log.getStatus()).isEqualTo(MaintenanceStatus.FAILED);
            assertThat(log.getReport()).contains("does not exist");
        });
    }

    private MediaEntity saveFileMedia(UUID id, byte[] content, StorageService storage) {
        MediaEntity media = mediaRepository.findById(id).orElseGet(() -> {
            MediaEntity entity = new MediaEntity();
            entity.setId(id);
            entity.setArchiveId(ARCHIVE_ID);
            entity.setType(MediaType.COMPLEX);
            entity.setLength((long) content.length);
            entity.setChecksum(Checksums.sha256(content));
            entity.setStorageMode(StorageMode.FILE);
            entity.setCreatedAt(LocalDateTime.now());
            return mediaRepository.save(entity);
        });
        MediaLocationEntity location = new MediaLocationEntity();
        location.setId(new LocationId(id, storage.getStorage().getName()));
        location.setArchiveId(ARCHIVE_ID);
        location.setFilePath(storage.write(id, content));
        location.setState(LocationState.AVAILABLE);
        location.setLastCheckedAt(LocalDateTime.now());
        mediaLocationRepository.save(location);
        return media;
    }

    private BucketLocationEntity saveBucket(UUID bucketId, UUID mediaId, StorageService storage,
                                            byte[] content, UUID orphanId, byte[] orphan) throws IOException {
        BucketEntity bucket = new BucketEntity();
        bucket.setId(bucketId);
        bucket.setArchiveId(ARCHIVE_ID);
        bucket.setState(BucketState.SEALED);
        bucket.setMediaCount(1L);
        bucket.setSize((long) content.length);
        bucket.setCreatedAt(LocalDateTime.now());
        bucket.setLastWriteAt(bucket.getCreatedAt());
        bucket.setSealedAt(bucket.getCreatedAt());
        bucketRepository.save(bucket);

        MediaEntity media = new MediaEntity();
        media.setId(mediaId);
        media.setArchiveId(ARCHIVE_ID);
        media.setType(MediaType.COMPLEX);
        media.setLength((long) content.length);
        media.setChecksum(Checksums.sha256(content));
        media.setStorageMode(StorageMode.ZIP);
        media.setBucketId(bucketId);
        media.setCreatedAt(LocalDateTime.now());
        mediaRepository.save(media);

        BucketLocationEntity location = new BucketLocationEntity();
        location.setId(new LocationId(bucketId, storage.getStorage().getName()));
        location.setArchiveId(ARCHIVE_ID);
        location.setFilePath(FilePathStrategy.archiveFilePath(bucketId, archiveConfig.getPathDepth()));
        location.setState(LocationState.AVAILABLE);
        location.setLastCheckedAt(LocalDateTime.now());
        bucketLocationRepository.save(location);
        Path path = storage.file(location.getFilePath()).toPath();
        Files.createDirectories(path.getParent());
        try (OutputStream file = Files.newOutputStream(path);
             ZipOutputStream zip = new ZipOutputStream(file)) {
            putEntry(zip, FilePathStrategy.entryName(mediaId), content);
            putEntry(zip, FilePathStrategy.entryName(orphanId), orphan);
        }
        return location;
    }

    private void addMissingBucketReplica(BucketLocationEntity source, StorageService target) {
        BucketLocationEntity location = copyBucketLocation(source, target);
        location.setState(LocationState.MISSING);
        bucketLocationRepository.save(location);
    }

    private void copyBucketReplica(BucketLocationEntity source, StorageService target) throws IOException {
        BucketLocationEntity location = copyBucketLocation(source, target);
        bucketLocationRepository.save(location);
        Path sourcePath = disk1.file(source.getFilePath()).toPath();
        Path targetPath = target.file(location.getFilePath()).toPath();
        Files.createDirectories(targetPath.getParent());
        Files.copy(sourcePath, targetPath);
    }

    private BucketLocationEntity copyBucketLocation(BucketLocationEntity source, StorageService target) {
        BucketLocationEntity location = new BucketLocationEntity();
        location.setId(new LocationId(source.getId().getObjectId(), target.getStorage().getName()));
        location.setArchiveId(ARCHIVE_ID);
        location.setFilePath(source.getFilePath());
        location.setState(LocationState.AVAILABLE);
        location.setLastCheckedAt(LocalDateTime.now());
        return location;
    }

    private static void putEntry(ZipOutputStream zip, String name, byte[] content) throws IOException {
        zip.putNextEntry(new ZipEntry(name));
        zip.write(content);
        zip.closeEntry();
    }

    private List<String> zipEntries(BucketLocationEntity location) throws IOException {
        try (ZipFile zip = new ZipFile(disk1.file(location.getFilePath()))) {
            return zip.stream().map(ZipEntry::getName).toList();
        }
    }

    private Storage storage(String name, Long maxSize) {
        return new Storage(name, root.resolve(name).toString(), maxSize);
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @EntityScan(basePackageClasses = MediaEntity.class)
    @EnableJpaRepositories(basePackageClasses = MediaRepository.class)
    static class JpaTestConfiguration {
    }
}
