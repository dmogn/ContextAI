package context.archive.service.bucket;

import context.archive.compress.ArchiveFactory;
import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.BucketState;
import context.archive.model.LocationId;
import context.archive.model.LocationState;
import context.archive.model.MediaEntity;
import context.archive.model.Storage;
import context.archive.repository.BucketLocationRepository;
import context.archive.repository.BucketRepository;
import context.archive.repository.MediaRepository;
import context.archive.service.ArchiveLockManager;
import context.archive.service.io.StorageRegistry;
import context.archive.service.io.StorageService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.context.annotation.Import;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.flyway.enabled=true",
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.datasource.url=jdbc:h2:mem:active_bucket;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
})
@ContextConfiguration(classes = ActiveBucketManagerTest.JpaTestConfiguration.class)
@Import({ArchiveConfig.class, ArchiveLockManager.class, ActiveBucketManager.class,
        ActiveBucketManagerTest.ClockConfiguration.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class ActiveBucketManagerTest {

    private static final UUID ARCHIVE_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");

    @TempDir
    private Path root;

    @Autowired
    private ArchiveConfig archiveConfig;

    @MockitoSpyBean
    private BucketRepository bucketRepository;

    @Autowired
    private BucketLocationRepository bucketLocationRepository;

    @Autowired
    private ActiveBucketManager manager;

    @Autowired
    private MutableClock clock;

    @MockitoBean
    private StorageRegistry storageRegistry;

    private StorageService disk1;
    private StorageService disk2;

    @BeforeEach
    void setUp() {
        manager.closeAll();
        bucketLocationRepository.deleteAll();
        bucketRepository.deleteAll();
        archiveConfig.getArchives().clear();
        ConfigArchive archive = new ConfigArchive();
        archive.setId(ARCHIVE_ID);
        archive.setName("main");
        archiveConfig.getArchives().add(archive);
        archiveConfig.setBucketIdleTimeout(Duration.ofSeconds(60));
        archiveConfig.setBucketMaxLifetime(Duration.ofMinutes(15));
        disk1 = new StorageService(new Storage("disk1", root.resolve("disk1").toString(), 750L), 2);
        disk2 = new StorageService(new Storage("disk2", root.resolve("disk2").toString(), 10_000L), 2);
    }

    @Test
    void closesBucketBeforeAppendWhenSelectedStorageLacksCapacity() {
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenReturn(List.of(disk1), List.of(disk2));
        byte[] firstBytes = new byte[500];
        byte[] secondBytes = new byte[300];
        new java.util.Random(1).nextBytes(firstBytes);
        new java.util.Random(2).nextBytes(secondBytes);
        MediaEntity first = media(firstBytes);
        MediaEntity second = media(secondBytes);

        BucketEntity firstBucket = manager.append(ARCHIVE_ID, first, firstBytes);
        BucketEntity secondBucket = manager.append(ARCHIVE_ID, second, secondBytes);

        assertThat(secondBucket.getId()).isNotEqualTo(firstBucket.getId());
        assertThat(bucketRepository.findById(firstBucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
        assertThat(bucketLocationRepository.findById(new LocationId(firstBucket.getId(), "disk1")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.AVAILABLE);
        assertThat(secondBucket.getState()).isEqualTo(BucketState.ACTIVE);
        manager.closeAll();
    }

    @Test
    void rejectsZipWhenRemainingAllowanceEqualsRawIncompressibleBytes() {
        byte[] content = new byte[4096];
        new java.util.Random(42).nextBytes(content);
        disk1 = new StorageService(new Storage("disk1", root.resolve("disk1").toString(),
                (long) content.length), 2);
        archiveConfig.getArchives().get(0).getStorages().add(disk1.getStorage());
        StorageRegistry realRegistry = new StorageRegistry(archiveConfig);
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenAnswer(invocation -> realRegistry.selectWriteStorages(
                        invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2)));

        assertThatThrownBy(() -> manager.append(ARCHIVE_ID, media(content), content))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("enough capacity");

        assertThat(disk1.usedBytes()).isZero();
    }

    @Test
    void closesIncompressibleZipWithinReservedCapacity() {
        byte[] content = new byte[4096];
        new java.util.Random(43).nextBytes(content);
        disk1 = new StorageService(new Storage("disk1", root.resolve("disk1").toString(),
                content.length + 1024L), 2);
        archiveConfig.getArchives().get(0).getStorages().add(disk1.getStorage());
        StorageRegistry realRegistry = new StorageRegistry(archiveConfig);
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenAnswer(invocation -> realRegistry.selectWriteStorages(
                        invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2)));

        BucketEntity bucket = manager.append(ARCHIVE_ID, media(content), content);
        manager.closeBucket(bucket.getId());

        BucketLocationEntity location = bucketLocationRepository
                .findById(new LocationId(bucket.getId(), "disk1")).orElseThrow();
        assertThat(location.getState()).isEqualTo(LocationState.AVAILABLE);
        assertThat(disk1.size(location.getFilePath())).isLessThanOrEqualTo(disk1.getStorage().getMaxSize());
    }

    @Test
    void closesZipAtExactConservativeReservationBoundary() throws IOException {
        byte[] content = new byte[4096];
        new java.util.Random(44).nextBytes(content);
        long reservation = ZipCapacity.admissionReservation(0, content.length);
        disk1 = new StorageService(new Storage("disk1", root.resolve("disk1").toString(), reservation), 2);
        archiveConfig.getArchives().get(0).getStorages().add(disk1.getStorage());
        StorageRegistry realRegistry = new StorageRegistry(archiveConfig);
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenAnswer(invocation -> realRegistry.selectWriteStorages(
                        invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2)));
        MediaEntity media = media(content);

        BucketEntity bucket = manager.append(ARCHIVE_ID, media, content);
        manager.closeBucket(bucket.getId());

        long compressionBound = content.length + (content.length >> 12) + (content.length >> 14)
                + (content.length >> 25) + 13L;
        long expectedReservation = 30L + 32L + 16L + compressionBound + 46L + 32L + 28L + 22L;
        verify(storageRegistry).selectWriteStorages(ARCHIVE_ID, 1, expectedReservation);
        BucketLocationEntity location = bucketLocationRepository
                .findById(new LocationId(bucket.getId(), "disk1")).orElseThrow();
        assertThat(location.getState()).isEqualTo(LocationState.AVAILABLE);
        assertThat(disk1.size(location.getFilePath())).isLessThanOrEqualTo(reservation);
        try (var archive = new ArchiveFactory().initFSFileArchive(ArchiveFactory.ArchiveImplementation.ZIP,
                disk1.file(location.getFilePath()))) {
            String entryName = context.archive.service.io.FilePathStrategy.entryName(media.getId());
            assertThat(archive.getEntries()).containsExactly(entryName);
            assertThat(archive.get(entryName)).isEqualTo(content);
        }
    }

    @Test
    void closeAllSealsReadableZipAndAvailableLocations() {
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenReturn(List.of(disk2));
        byte[] bytes = "zip-entry-content".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        MediaEntity media = media(bytes);
        BucketEntity bucket = manager.append(ARCHIVE_ID, media, bytes);

        manager.closeAll();

        BucketEntity sealed = bucketRepository.findById(bucket.getId()).orElseThrow();
        assertThat(sealed.getState()).isEqualTo(BucketState.SEALED);
        assertThat(sealed.getSealedAt()).isNotNull();
        String path = bucketLocationRepository.findById(new LocationId(bucket.getId(), "disk2"))
                .orElseThrow().getFilePath();
        try (var archive = new ArchiveFactory().initFSFileArchive(ArchiveFactory.ArchiveImplementation.ZIP,
                root.resolve("disk2").resolve(path).toFile())) {
            assertThat(archive.getEntries()).containsExactly(context.archive.service.io.FilePathStrategy.entryName(media.getId()));
            assertThat(archive.get(context.archive.service.io.FilePathStrategy.entryName(media.getId()))).isEqualTo(bytes);
        } catch (java.io.IOException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void closeForArchiveSealsItsActiveBucket() {
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenReturn(List.of(disk2));
        byte[] bytes = "archive-close".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        BucketEntity bucket = manager.append(ARCHIVE_ID, media(bytes), bytes);

        manager.closeForArchive(ARCHIVE_ID);

        assertThat(bucketRepository.findById(bucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
    }

    @Test
    void closesBucketAfterIdleAndMaximumLifetime() {
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenReturn(List.of(disk2));
        byte[] content = "timeout-content".getBytes(java.nio.charset.StandardCharsets.UTF_8);

        BucketEntity idleBucket = manager.append(ARCHIVE_ID, media(content), content);
        clock.advanceBy(archiveConfig.getBucketIdleTimeout().plusSeconds(1));
        manager.closeExpired();

        assertThat(bucketRepository.findById(idleBucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);

        BucketEntity lifetimeBucket = manager.append(ARCHIVE_ID, media(content), content);
        clock.advanceBy(archiveConfig.getBucketMaxLifetime().plusSeconds(1));
        manager.closeExpired();

        assertThat(bucketRepository.findById(lifetimeBucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
    }

    @Test
    void closesAtExactIdleBoundaryButNotBeforeIt() {
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenReturn(List.of(disk2));
        byte[] content = "idle-boundary".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        BucketEntity bucket = manager.append(ARCHIVE_ID, media(content), content);

        clock.advanceBy(archiveConfig.getBucketIdleTimeout().minusNanos(1));
        manager.closeExpired();
        assertThat(bucket.getState()).isEqualTo(BucketState.ACTIVE);

        clock.advanceBy(Duration.ofNanos(1));
        manager.closeExpired();
        assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);
    }

    @Test
    void maximumLifetimeClosesBucketEvenAfterRecentWrite() {
        archiveConfig.setBucketIdleTimeout(Duration.ofHours(1));
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenReturn(List.of(disk2));
        byte[] content = "lifetime-content".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        BucketEntity bucket = manager.append(ARCHIVE_ID, media(content), content);

        clock.advanceBy(Duration.ofMinutes(10));
        assertThat(manager.append(ARCHIVE_ID, media(content), content).getId()).isEqualTo(bucket.getId());
        clock.advanceBy(Duration.ofMinutes(5));
        manager.closeExpired();

        assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);
        assertThat(bucket.getLastWriteAt()).isBefore(bucket.getSealedAt());
    }

    @Test
    void closeExpiredAttemptsLaterBucketsAndAggregatesFailures() {
        List<UUID> archiveIds = List.of(ARCHIVE_ID, UUID.randomUUID(), UUID.randomUUID());
        for (int i = 1; i < archiveIds.size(); i++) {
            ConfigArchive archive = new ConfigArchive();
            archive.setId(archiveIds.get(i));
            archive.setName("archive-" + i);
            archiveConfig.getArchives().add(archive);
        }
        byte[] content = "scheduled-close".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        for (UUID archiveId : archiveIds) {
            when(storageRegistry.selectWriteStorages(eq(archiveId), eq(1), anyLong()))
                    .thenReturn(List.of(disk2));
            manager.append(archiveId, media(archiveId, content), content);
        }
        clock.advanceBy(archiveConfig.getBucketIdleTimeout().plusSeconds(1));
        Map<?, ?> activeById = (Map<?, ?>) ReflectionTestUtils.getField(manager, "activeById");
        List<UUID> candidateOrder = activeById.keySet().stream().map(UUID.class::cast).toList();
        IllegalStateException firstFailure = new IllegalStateException("first close failure");
        IllegalStateException secondFailure = new IllegalStateException("second close failure");
        doThrow(firstFailure).when(bucketRepository).save(argThat(
                bucket -> bucket.getId().equals(candidateOrder.get(0))));
        doThrow(secondFailure).when(bucketRepository).save(argThat(
                bucket -> bucket.getId().equals(candidateOrder.get(1))));

        assertThatThrownBy(manager::closeExpired).isSameAs(firstFailure);

        assertThat(firstFailure.getSuppressed()).containsExactly(secondFailure);
        assertThat(bucketRepository.findById(candidateOrder.get(0))).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.ACTIVE);
        assertThat(bucketRepository.findById(candidateOrder.get(1))).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.ACTIVE);
        assertThat(bucketRepository.findById(candidateOrder.get(2))).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
    }

    @Test
    void allReplicaCloseFailureRetainsBucketForSuccessfulRetry() throws IOException {
        archiveConfig.getArchives().get(0).setMirroringEnabled(true);
        CloseFailingStorage first = new CloseFailingStorage("close-disk1");
        CloseFailingStorage second = new CloseFailingStorage("close-disk2");
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(2), anyLong()))
                .thenReturn(List.of(first, second));
        byte[] content = "retry-close".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        MediaEntity media = media(content);
        BucketEntity bucket = manager.append(ARCHIVE_ID, media, content);

        assertThatThrownBy(() -> manager.closeBucket(bucket.getId()))
                .isInstanceOf(java.io.UncheckedIOException.class);

        assertThat(manager.hasOpenStreams(bucket.getId())).isTrue();
        assertThat(bucket.getState()).isEqualTo(BucketState.ACTIVE);
        assertThat(bucket.getSealedAt()).isNull();
        assertThat(bucketRepository.findById(bucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.ACTIVE);

        first.failClose = false;
        second.failClose = false;
        manager.closeBucket(bucket.getId());

        assertThat(manager.hasOpenStreams(bucket.getId())).isFalse();
        assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);
        assertThat(bucketRepository.findById(bucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
        List<BucketLocationEntity> locations = bucketLocationRepository
                .findByIdObjectIdOrderByIdStorageNameAsc(bucket.getId());
        assertThat(locations).hasSize(2)
                .allSatisfy(location -> assertThat(location.getState()).isEqualTo(LocationState.AVAILABLE));
        for (BucketLocationEntity location : locations) {
            StorageService storage = location.getId().getStorageName().equals(first.getStorage().getName())
                    ? first : second;
            try (var archive = new ArchiveFactory().initFSFileArchive(ArchiveFactory.ArchiveImplementation.ZIP,
                    storage.file(location.getFilePath()))) {
                String entryName = context.archive.service.io.FilePathStrategy.entryName(media.getId());
                assertThat(archive.getEntries()).containsExactly(entryName);
                assertThat(archive.get(entryName)).isEqualTo(content);
            }
        }
    }

    @Test
    void partialCloseRetainsFailedStreamForRetryWithoutChangingSealedMetadata() throws IOException {
        archiveConfig.getArchives().get(0).setMirroringEnabled(true);
        CloseFailingStorage first = new CloseFailingStorage("partial-close-disk1");
        CloseFailingStorage second = new CloseFailingStorage("partial-close-disk2");
        second.failClose = false;
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(2), anyLong()))
                .thenReturn(List.of(first, second));
        byte[] content = "partial-close-retry".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        MediaEntity media = media(content);
        BucketEntity bucket = manager.append(ARCHIVE_ID, media, content);

        manager.closeBucket(bucket.getId());

        assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);
        assertThat(manager.hasOpenStreams(bucket.getId())).isTrue();
        assertThat(first.openHandleCount()).isOne();
        assertThat(second.openHandleCount()).isZero();
        java.time.LocalDateTime sealedAt = bucket.getSealedAt();
        assertThat(bucketLocationRepository.findById(new LocationId(bucket.getId(),
                first.getStorage().getName()))).get().extracting(BucketLocationEntity::getState)
                .isEqualTo(LocationState.MISSING);

        assertThatThrownBy(() -> manager.closeBucket(bucket.getId()))
                .isInstanceOf(java.io.UncheckedIOException.class);
        assertThat(first.openHandleCount()).isOne();
        assertThat(manager.hasOpenStreams(bucket.getId())).isTrue();
        assertThat(bucket.getSealedAt()).isEqualTo(sealedAt);

        first.failClose = false;
        manager.closeBucket(bucket.getId());

        assertThat(first.openHandleCount()).isZero();
        assertThat(manager.hasOpenStreams(bucket.getId())).isFalse();
        assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);
        assertThat(bucket.getSealedAt()).isEqualTo(sealedAt);
        List<BucketLocationEntity> locations = bucketLocationRepository
                .findByIdObjectIdOrderByIdStorageNameAsc(bucket.getId());
        assertThat(locations).hasSize(2)
                .allSatisfy(location -> assertThat(location.getState()).isEqualTo(LocationState.AVAILABLE));
        for (BucketLocationEntity location : locations) {
            StorageService storage = location.getId().getStorageName().equals(first.getStorage().getName())
                    ? first : second;
            try (var archive = new ArchiveFactory().initFSFileArchive(ArchiveFactory.ArchiveImplementation.ZIP,
                    storage.file(location.getFilePath()))) {
                String entryName = context.archive.service.io.FilePathStrategy.entryName(media.getId());
                assertThat(archive.getEntries()).containsExactly(entryName);
                assertThat(archive.get(entryName)).isEqualTo(content);
            }
        }
    }

    @Test
    void closeForArchiveDrainsPendingCreatedByActiveClose() {
        archiveConfig.getArchives().get(0).setMirroringEnabled(true);
        CloseFailingStorage first = new CloseFailingStorage("archive-active-pending-disk1");
        CloseFailingStorage second = new CloseFailingStorage("archive-active-pending-disk2");
        first.failCloseOnce = true;
        second.failClose = false;
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(2), anyLong()))
                .thenReturn(List.of(first, second));
        byte[] content = "archive-active-pending".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        BucketEntity bucket = manager.append(ARCHIVE_ID, media(content), content);

        manager.closeForArchive(ARCHIVE_ID);

        assertThat(manager.hasOpenStreams(bucket.getId())).isFalse();
        assertThat(first.openHandleCount()).isZero();
        assertThat(second.openHandleCount()).isZero();
        assertThat(bucketRepository.findById(bucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
    }

    @Test
    void closeForArchiveAttemptsEveryPendingAndAggregatesFailures() {
        archiveConfig.getArchives().get(0).setMirroringEnabled(true);
        CloseFailingStorage first = new CloseFailingStorage("archive-pending-first");
        CloseFailingStorage second = new CloseFailingStorage("archive-pending-second");
        CloseFailingStorage firstHealthy = new CloseFailingStorage("archive-pending-first-healthy");
        CloseFailingStorage secondHealthy = new CloseFailingStorage("archive-pending-second-healthy");
        firstHealthy.failClose = false;
        secondHealthy.failClose = false;
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(2), anyLong()))
                .thenReturn(List.of(first, firstHealthy), List.of(second, secondHealthy));
        byte[] content = "archive-multi-pending".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        BucketEntity firstBucket = manager.append(ARCHIVE_ID, media(content), content);
        manager.closeBucket(firstBucket.getId());
        BucketEntity secondBucket = manager.append(ARCHIVE_ID, media(content), content);
        manager.closeBucket(secondBucket.getId());

        Throwable failure = org.assertj.core.api.Assertions.catchThrowable(() -> manager.closeForArchive(ARCHIVE_ID));
        int firstAttempts = first.closeAttempts;
        int secondAttempts = second.closeAttempts;
        first.failClose = false;
        second.failClose = false;
        manager.closeForArchive(ARCHIVE_ID);

        assertThat(failure).isInstanceOf(java.io.UncheckedIOException.class);
        assertThat(failure.getSuppressed()).hasSize(1);
        assertThat(firstAttempts).isEqualTo(2);
        assertThat(secondAttempts).isEqualTo(2);
        assertThat(manager.hasOpenStreams(firstBucket.getId())).isFalse();
        assertThat(manager.hasOpenStreams(secondBucket.getId())).isFalse();
    }

    @Test
    void closeSaveFailureRestoresActiveStateAndAllowsSealingRetry() {
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenReturn(List.of(disk2));
        byte[] content = "retry-save".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        BucketEntity bucket = manager.append(ARCHIVE_ID, media(content), content);
        IllegalStateException failure = new IllegalStateException("Injected save failure");
        doThrow(failure).when(bucketRepository)
                .save(argThat(candidate -> candidate.getId().equals(bucket.getId())));

        assertThatThrownBy(() -> manager.closeBucket(bucket.getId())).isSameAs(failure);

        assertThat(bucket.getState()).isEqualTo(BucketState.ACTIVE);
        assertThat(bucket.getSealedAt()).isNull();
        assertThat(manager.hasOpenStreams(bucket.getId())).isTrue();

        reset(bucketRepository);
        manager.closeBucket(bucket.getId());

        assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);
        assertThat(bucket.getSealedAt()).isNotNull();
        assertThat(manager.hasOpenStreams(bucket.getId())).isFalse();
    }

    private static MediaEntity media(byte[] bytes) {
        return media(ARCHIVE_ID, bytes);
    }

    private static MediaEntity media(UUID archiveId, byte[] bytes) {
        MediaEntity media = new MediaEntity();
        media.setId(UUID.randomUUID());
        media.setArchiveId(archiveId);
        media.setLength((long) bytes.length);
        return media;
    }

    private final class CloseFailingStorage extends StorageService {

        private volatile boolean failClose = true;
        private boolean failCloseOnce;
        private int closeAttempts;
        private int opened;
        private int closed;

        private CloseFailingStorage(String name) {
            super(new Storage(name, root.resolve(name).toString(), 10_000L), 2);
        }

        @Override
        public OutputStream openArchiveOutputStream(UUID id) {
            OutputStream output = super.openArchiveOutputStream(id);
            opened++;
            return new FilterOutputStream(output) {
                @Override
                public void close() throws IOException {
                    closeAttempts++;
                    if (failClose) {
                        if (failCloseOnce) {
                            failClose = false;
                        }
                        throw new IOException("Injected close failure");
                    }
                    super.close();
                    closed++;
                }
            };
        }

        private int openHandleCount() {
            return opened - closed;
        }
    }

    @TestConfiguration
    static class ClockConfiguration {

        @Bean
        MutableClock clock() {
            return new MutableClock();
        }
    }

    static final class MutableClock extends Clock {

        private Instant instant = Instant.parse("2026-01-01T00:00:00Z");

        void advanceBy(Duration duration) {
            instant = instant.plus(duration);
        }

        @Override
        public Instant instant() {
            return instant;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            if (!ZoneOffset.UTC.equals(zone)) {
                throw new IllegalArgumentException("UTC only");
            }
            return this;
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @EntityScan(basePackageClasses = MediaEntity.class)
    @EnableJpaRepositories(basePackageClasses = MediaRepository.class)
    static class JpaTestConfiguration {
    }
}
