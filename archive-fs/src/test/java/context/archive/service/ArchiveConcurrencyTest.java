package context.archive.service;

import context.archive.config.ArchiveConfig;
import context.archive.config.ArchiveFsLifecycleConfiguration;
import context.archive.config.ConfigArchive;
import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.BucketState;
import context.archive.model.LocationState;
import context.archive.model.MaintenanceLogEntity;
import context.archive.model.MaintenanceOperation;
import context.archive.model.MaintenanceStatus;
import context.archive.model.Media;
import context.archive.model.MediaEntity;
import context.archive.model.MediaType;
import context.archive.model.Storage;
import context.archive.model.StorageMode;
import context.archive.repository.BucketLocationRepository;
import context.archive.repository.BucketRepository;
import context.archive.repository.MaintenanceLogRepository;
import context.archive.repository.MediaLocationRepository;
import context.archive.repository.MediaRepository;
import context.archive.service.bucket.ActiveBucketManager;
import context.archive.service.io.Checksums;
import context.archive.service.io.FilePathStrategy;
import context.archive.service.io.StorageRegistry;
import context.archive.service.io.StorageService;
import context.archive.service.maintenance.ArchiveMaintenanceService;
import context.archive.service.maintenance.MaintenanceLogger;
import context.archive.service.maintenance.MaintenanceReport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.context.annotation.Import;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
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
        "spring.datasource.url=jdbc:h2:mem:archive_concurrency;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
})
@ContextConfiguration(classes = ArchiveConcurrencyTest.JpaTestConfiguration.class)
@Import({ArchiveConfig.class, ArchiveFsLifecycleConfiguration.class, MediaMapper.class, ArchiveLockManager.class,
        ReplicaManager.class, ActiveBucketManager.class, FSMediaServiceImpl.class,
        MaintenanceLogger.class, ArchiveMaintenanceService.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class ArchiveConcurrencyTest {

    private static final UUID ARCHIVE_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");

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
    private MaintenanceLogRepository maintenanceLogRepository;
    @Autowired
    private ActiveBucketManager activeBucketManager;
    @Autowired
    private ArchiveMaintenanceService maintenance;
    @Autowired
    private FSMediaServiceImpl service;

    @MockitoBean
    private StorageRegistry storageRegistry;

    private StorageService disk1;
    private StorageService disk2;
    private StorageService disk3;

    @BeforeEach
    void setUp() {
        activeBucketManager.closeAll();
        maintenanceLogRepository.deleteAll();
        mediaLocationRepository.deleteAll();
        bucketLocationRepository.deleteAll();
        mediaRepository.deleteAll();
        bucketRepository.deleteAll();
        archiveConfig.setVerifyChecksum(true);
        archiveConfig.setSizeLimitForInlineText(64 * 1024);
        archiveConfig.setSizeLimitForSeparatedFile(256 * 1024);
        archiveConfig.setSizeLimitForArchive(256 * 1024 * 1024);
        archiveConfig.setCountLimitForArchive(25);
        archiveConfig.setPathDepth(2);
        archiveConfig.setBucketIdleTimeout(Duration.ofSeconds(60));
        archiveConfig.setBucketMaxLifetime(Duration.ofMinutes(15));
        archiveConfig.setRebalanceTargetFillRatio(0.8);

        disk1 = storage("disk1");
        disk2 = storage("disk2");
        disk3 = storage("disk3");
        ConfigArchive archive = new ConfigArchive();
        archive.setId(ARCHIVE_ID);
        archive.setName("main");
        archive.setMirroringEnabled(true);
        archive.getStorages().addAll(List.of(disk1.getStorage(), disk2.getStorage(), disk3.getStorage()));
        archiveConfig.getArchives().clear();
        archiveConfig.getArchives().add(archive);
        lenient().when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), anyInt(), anyLong()))
                .thenAnswer(invocation -> invocation.getArgument(1, Integer.class) == 1
                        ? List.of(disk1) : List.of(disk1, disk2));
        lenient().when(storageRegistry.storage(eq(ARCHIVE_ID), anyString())).thenAnswer(invocation ->
                switch (invocation.getArgument(1, String.class)) {
                    case "disk1" -> disk1;
                    case "disk2" -> disk2;
                    case "disk3" -> disk3;
                    default -> throw new IllegalArgumentException("Unknown test storage");
                });
    }

    @Test
    @Timeout(120)
    void parallelSavesAndReadsPreserveEveryMedia() throws Exception {
        List<Media> media = IntStream.range(0, 100)
                .mapToObj(i -> Media.builder().id(UUID.randomUUID()).type(MediaType.IMAGE).build())
                .toList();
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            CountDownLatch saveStart = new CountDownLatch(1);
            List<Future<Object>> saves = media.stream()
                    .map(item -> executor.submit(() -> {
                        saveStart.await();
                        service.saveContent(ARCHIVE_ID, item, content(item.getId()));
                        return null;
                    }))
                    .toList();
            saveStart.countDown();
            for (Future<?> save : saves) {
                save.get(30, SECONDS);
            }

            CountDownLatch readStart = new CountDownLatch(1);
            List<Future<byte[]>> reads = media.stream()
                    .map(item -> executor.submit(() -> {
                        readStart.await();
                        return service.getContent(item.getId());
                    }))
                    .toList();
            readStart.countDown();
            for (int i = 0; i < reads.size(); i++) {
                assertThat(reads.get(i).get(30, SECONDS)).isEqualTo(content(media.get(i).getId()));
            }
        } finally {
            shutdown(executor);
        }

        assertThat(bucketRepository.count()).isEqualTo(4);
        assertCompleteArchive(media, Set.of("disk1", "disk2"));
        assertThat(mediaLocationRepository.count()).isZero();
    }

    @Test
    @Timeout(120)
    void parallelCloseReadRewriteAndRebalancePreserveEveryMedia() throws Exception {
        archiveConfig.setCountLimitForArchive(100);
        List<Media> media = IntStream.range(0, 24)
                .mapToObj(i -> Media.builder().id(UUID.randomUUID()).type(MediaType.IMAGE).build())
                .toList();
        for (Media item : media) {
            service.saveContent(ARCHIVE_ID, item, content(item.getId()));
        }
        UUID bucketId = mediaRepository.findById(media.get(0).getId()).orElseThrow().getBucketId();
        assertThat(activeBucketManager.hasOpenStreams(bucketId)).isTrue();
        archiveConfig.setBucketIdleTimeout(Duration.ofNanos(1));
        disk1.getStorage().setMaxSize(disk1.usedBytes() + media.size() * (46L + 32L) + 22L);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        Future<byte[]> read;
        Future<MaintenanceReport> rewrite;
        Future<MaintenanceReport> rebalance;
        try {
            CountDownLatch start = new CountDownLatch(1);
            Future<?> closeExpired = executor.submit(() -> {
                start.await();
                activeBucketManager.closeExpired();
                return null;
            });
            read = executor.submit(() -> {
                start.await();
                return service.getContent(media.get(0).getId());
            });
            rewrite = executor.submit(() -> {
                start.await();
                return maintenance.rewrite(ARCHIVE_ID);
            });
            rebalance = executor.submit(() -> {
                start.await();
                return maintenance.rebalance(ARCHIVE_ID);
            });
            start.countDown();

            closeExpired.get(30, SECONDS);
            assertThat(read.get(30, SECONDS)).isEqualTo(content(media.get(0).getId()));
            MaintenanceReport rewriteReport = rewrite.get(30, SECONDS);
            assertThat(rewriteReport.errors()).isEmpty();
            assertThat(rewriteReport.scanned()).isEqualTo(2);
            assertThat(rewriteReport.updated()).isEqualTo(2);
            MaintenanceReport rebalanceReport = rebalance.get(30, SECONDS);
            assertThat(rebalanceReport.errors()).isEmpty();
            assertThat(rebalanceReport.updated()).isPositive();
        } finally {
            shutdown(executor);
        }

        assertThat(activeBucketManager.hasOpenStreams(bucketId)).isFalse();
        assertCompleteArchive(media, Set.of());
        assertThat(maintenanceLogRepository.findAll()).hasSize(2).allSatisfy(log -> {
            assertThat(log.getStatus()).isEqualTo(MaintenanceStatus.SUCCEEDED);
            assertThat(log.getOperation()).isIn(MaintenanceOperation.REWRITE, MaintenanceOperation.REBALANCE);
        });
        assertThat(maintenanceLogRepository.findAll().stream().map(MaintenanceLogEntity::getOperation))
                .containsExactlyInAnyOrder(MaintenanceOperation.REWRITE, MaintenanceOperation.REBALANCE);
    }

    private void assertCompleteArchive(List<Media> media, Set<String> expectedStorages) throws IOException {
        assertThat(mediaRepository.count()).isEqualTo(media.size());
        Map<UUID, List<MediaEntity>> mediaByBucket = new HashMap<>();
        for (Media item : media) {
            MediaEntity entity = mediaRepository.findById(item.getId()).orElseThrow();
            assertThat(entity.getArchiveId()).isEqualTo(ARCHIVE_ID);
            assertThat(entity.getStorageMode()).isEqualTo(StorageMode.ZIP);
            assertThat(entity.getChecksum()).isEqualTo(Checksums.sha256(content(item.getId())));
            assertThat(entity.getLength()).isEqualTo(content(item.getId()).length);
            assertThat(entity.getBucketId()).isNotNull();
            mediaByBucket.computeIfAbsent(entity.getBucketId(), ignored -> new ArrayList<>()).add(entity);
        }

        List<BucketEntity> buckets = bucketRepository.findAll();
        assertThat(buckets).hasSize(mediaByBucket.size());
        assertThat(buckets.stream().mapToLong(BucketEntity::getMediaCount).sum()).isEqualTo(media.size());
        for (BucketEntity bucket : buckets) {
            List<MediaEntity> bucketMedia = mediaByBucket.get(bucket.getId());
            assertThat(bucketMedia).isNotNull();
            assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);
            assertThat(bucket.getSealedAt()).isNotNull();
            assertThat(bucket.getMediaCount()).isEqualTo(bucketMedia.size());
            assertThat(bucket.getSize()).isEqualTo(bucketMedia.stream()
                    .mapToLong(item -> content(item.getId()).length).sum());

            List<BucketLocationEntity> locations = bucketLocationRepository
                    .findByIdObjectIdOrderByIdStorageNameAsc(bucket.getId());
            assertThat(locations).hasSize(2);
            assertThat(locations).allSatisfy(location -> {
                assertThat(location.getArchiveId()).isEqualTo(ARCHIVE_ID);
                assertThat(location.getState()).isEqualTo(LocationState.AVAILABLE);
                assertThat(location.getFilePath()).isEqualTo(
                        FilePathStrategy.archiveFilePath(bucket.getId(), archiveConfig.getPathDepth()));
            });
            if (!expectedStorages.isEmpty()) {
                assertThat(locations.stream().map(location -> location.getId().getStorageName()))
                        .containsExactlyInAnyOrderElementsOf(expectedStorages);
            }
            for (BucketLocationEntity location : locations) {
                assertZipReplica(location, bucketMedia);
            }
        }
    }

    private void assertZipReplica(BucketLocationEntity location, List<MediaEntity> expectedMedia) throws IOException {
        StorageService storage = storageRegistry.storage(ARCHIVE_ID, location.getId().getStorageName());
        try (ZipFile zip = new ZipFile(storage.file(location.getFilePath()))) {
            List<? extends ZipEntry> entries = zip.stream().toList();
            assertThat(entries.stream().map(ZipEntry::getName)).doesNotHaveDuplicates();
            assertThat(entries.stream().map(ZipEntry::getName)).containsExactlyInAnyOrderElementsOf(
                    expectedMedia.stream().map(item -> FilePathStrategy.entryName(item.getId())).toList());
            for (ZipEntry entry : entries) {
                UUID mediaId = mediaId(entry.getName());
                try (InputStream input = zip.getInputStream(entry)) {
                    assertThat(input.readAllBytes()).isEqualTo(content(mediaId));
                }
            }
        }
    }

    private StorageService storage(String name) {
        return new StorageService(new Storage(name, root.resolve(name).toString(), null), archiveConfig.getPathDepth());
    }

    private static UUID mediaId(String entryName) {
        return UUID.fromString(entryName.replaceFirst(
                "(.{8})(.{4})(.{4})(.{4})(.{12})", "$1-$2-$3-$4-$5"));
    }

    private static byte[] content(UUID id) {
        return id.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static void shutdown(ExecutorService executor) throws InterruptedException {
        executor.shutdownNow();
        assertThat(executor.awaitTermination(30, SECONDS)).isTrue();
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @EntityScan(basePackageClasses = MediaEntity.class)
    @EnableJpaRepositories(basePackageClasses = MediaRepository.class)
    static class JpaTestConfiguration {
    }
}
