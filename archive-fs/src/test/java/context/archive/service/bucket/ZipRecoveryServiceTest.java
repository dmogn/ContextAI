package context.archive.service.bucket;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.BucketState;
import context.archive.model.LocationId;
import context.archive.model.LocationState;
import context.archive.model.MediaEntity;
import context.archive.model.MediaType;
import context.archive.model.Storage;
import context.archive.model.StorageMode;
import context.archive.repository.BucketLocationRepository;
import context.archive.repository.BucketRepository;
import context.archive.repository.MediaRepository;
import context.archive.service.ArchiveLockManager;
import context.archive.service.io.Checksums;
import context.archive.service.io.FilePathStrategy;
import context.archive.service.io.StorageRegistry;
import context.archive.service.io.StorageService;
import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.apache.commons.compress.archivers.zip.ZipArchiveInputStream;
import org.apache.commons.compress.archivers.zip.ZipArchiveOutputStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.flyway.enabled=true",
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.datasource.url=jdbc:h2:mem:zip_recovery;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
})
@ContextConfiguration(classes = ZipRecoveryServiceTest.JpaTestConfiguration.class)
@Import({ArchiveConfig.class, ArchiveLockManager.class, ZipRecoveryService.class,
        ZipRecoveryServiceTest.ClockConfiguration.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class ZipRecoveryServiceTest {

    private static final UUID ARCHIVE_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private static final byte[] CONTENT = "complete-entry-content".getBytes(UTF_8);
    private static final byte[] OTHER_CONTENT = "other-complete-entry".getBytes(UTF_8);

    @TempDir
    private Path root;

    @Autowired
    private ArchiveConfig archiveConfig;

    @Autowired
    private BucketRepository bucketRepository;

    @Autowired
    private BucketLocationRepository bucketLocationRepository;

    @Autowired
    private MediaRepository mediaRepository;

    @Autowired
    private ZipRecoveryService recovery;

    @MockitoBean
    private StorageRegistry storageRegistry;

    @MockitoSpyBean
    private ArchiveLockManager archiveLockManager;

    @MockitoBean
    private ActiveBucketManager activeBucketManager;

    private StorageService disk1;
    private StorageService disk2;

    @BeforeEach
    void setUp() {
        mediaRepository.deleteAll();
        bucketLocationRepository.deleteAll();
        bucketRepository.deleteAll();
        archiveConfig.setVerifyChecksum(true);
        archiveConfig.getArchives().clear();
        ConfigArchive archive = new ConfigArchive();
        archive.setId(ARCHIVE_ID);
        archive.setName("main");
        archiveConfig.getArchives().add(archive);
        disk1 = new StorageService(new Storage("disk1", root.resolve("disk1").toString(), 100_000L), 2);
        disk2 = new StorageService(new Storage("disk2", root.resolve("disk2").toString(), 100_000L), 2);
        when(storageRegistry.storage(ARCHIVE_ID, "disk1")).thenReturn(disk1);
        when(storageRegistry.storage(ARCHIVE_ID, "disk2")).thenReturn(disk2);
    }

    @Test
    void recoversCompleteEntriesAndDropsTruncatedTail() throws IOException {
        UUID complete = UUID.randomUUID();
        Path archive = root.resolve("truncated.zip");
        writeCrashedZip(archive, entries(entry(complete), CONTENT), entry(UUID.randomUUID()), CONTENT);

        Path recovered = recovery.recover(archive);

        assertThat(recovered).isEqualTo(archive);
        assertThat(zipEntries(recovered)).containsOnlyKeys(entry(complete));
        assertThat(zipEntries(recovered).get(entry(complete))).isEqualTo(CONTENT);
        try (var paths = Files.list(root)) {
            assertThat(paths).allMatch(path -> !path.getFileName().toString().contains(".recovery-"));
        }
    }

    @Test
    void recoverActiveBucketsSealsBucketAndPreservesUnknownEntries() throws IOException {
        BucketEntity bucket = activeBucket();
        BucketLocationEntity location = location(bucket, disk1);
        String unknown = entry(UUID.randomUUID());
        writeCrashedZip(path(location), entries(unknown, CONTENT), entry(UUID.randomUUID()), OTHER_CONTENT);

        recovery.recoverActiveBuckets();

        assertThat(bucketRepository.findById(bucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
        assertThat(bucketRepository.findById(bucket.getId())).get()
                .extracting(BucketEntity::getSealedAt).isNotNull();
        assertThat(locationState(location)).isEqualTo(LocationState.AVAILABLE);
        BucketLocationEntity recoveredLocation = bucketLocationRepository.findById(location.getId()).orElseThrow();
        assertThat(recoveredLocation.getPhysicalEntryCount()).isEqualTo(1L);
        assertThat(zipEntries(path(location))).containsOnlyKeys(unknown);
    }

    @Test
    void validReplicaRepairsDamagedReplicaWithoutLosingUnknownEntries() throws IOException {
        BucketEntity bucket = activeBucket();
        BucketLocationEntity first = location(bucket, disk1);
        BucketLocationEntity second = location(bucket, disk2);
        UUID mediaId = UUID.randomUUID();
        media(bucket, mediaId, CONTENT);
        String sourceUnknown = entry(UUID.randomUUID());
        String targetUnknown = entry(UUID.randomUUID());
        writeZip(path(first), entries(entry(mediaId), CONTENT, sourceUnknown, OTHER_CONTENT));
        writeCrashedZip(path(second), entries(targetUnknown, OTHER_CONTENT), entry(UUID.randomUUID()), CONTENT);

        recovery.recoverActiveBuckets();

        assertThat(locationState(first)).isEqualTo(LocationState.AVAILABLE);
        assertThat(locationState(second)).isEqualTo(LocationState.AVAILABLE);
        assertThat(bucketRepository.findById(bucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
        assertThat(zipEntries(path(first))).containsOnlyKeys(entry(mediaId), sourceUnknown);
        assertThat(zipEntries(path(second))).containsOnlyKeys(entry(mediaId), sourceUnknown, targetUnknown);
        assertThat(zipEntries(path(second)).get(entry(mediaId))).isEqualTo(CONTENT);
        assertThat(zipEntries(path(second)).get(targetUnknown)).isEqualTo(OTHER_CONTENT);
    }

    @Test
    void duplicateKnownEntryIsCorruptAndRepairedFromHealthyReplica() throws IOException {
        BucketEntity bucket = activeBucket();
        BucketLocationEntity duplicate = location(bucket, disk1);
        UUID mediaId = UUID.randomUUID();
        media(bucket, mediaId, CONTENT);
        String targetUnknown = entry(UUID.randomUUID());
        Files.createDirectories(path(duplicate).getParent());
        try (ZipArchiveOutputStream output = new ZipArchiveOutputStream(Files.newOutputStream(path(duplicate)))) {
            output.putArchiveEntry(new ZipArchiveEntry(entry(mediaId)));
            output.write(CONTENT);
            output.closeArchiveEntry();
            output.putArchiveEntry(new ZipArchiveEntry(entry(mediaId)));
            output.write(CONTENT);
            output.closeArchiveEntry();
            output.putArchiveEntry(new ZipArchiveEntry(targetUnknown));
            output.write(OTHER_CONTENT);
            output.closeArchiveEntry();
        }

        assertThatIllegalStateException().isThrownBy(recovery::recoverActiveBuckets);
        assertThat(locationState(duplicate)).isEqualTo(LocationState.CORRUPT);

        BucketLocationEntity healthy = location(bucket, disk2);
        String sourceUnknown = entry(UUID.randomUUID());
        writeZip(path(healthy), entries(entry(mediaId), CONTENT, sourceUnknown, CONTENT));
        recovery.recoverActiveBuckets();

        assertThat(locationState(healthy)).isEqualTo(LocationState.AVAILABLE);
        assertThat(locationState(duplicate)).isEqualTo(LocationState.AVAILABLE);
        assertThat(zipEntries(path(duplicate))).containsOnlyKeys(entry(mediaId), sourceUnknown, targetUnknown);
        assertThat(zipEntries(path(duplicate)).get(entry(mediaId))).isEqualTo(CONTENT);
        assertThat(zipEntries(path(duplicate)).get(sourceUnknown)).isEqualTo(CONTENT);
        assertThat(zipEntries(path(duplicate)).get(targetUnknown)).isEqualTo(OTHER_CONTENT);
    }

    @Test
    void repairOfCorruptLocationPreservesItsCompleteUnknownEntries() throws IOException {
        BucketEntity bucket = activeBucket();
        BucketLocationEntity first = location(bucket, disk1);
        BucketLocationEntity second = location(bucket, disk2);
        UUID mediaId = UUID.randomUUID();
        media(bucket, mediaId, CONTENT);
        String targetUnknown = entry(UUID.randomUUID());
        writeZip(path(first), entries(entry(mediaId), CONTENT));
        writeCrashedZip(path(second), entries(targetUnknown, OTHER_CONTENT), entry(UUID.randomUUID()), CONTENT);
        second.setState(LocationState.CORRUPT);
        bucketLocationRepository.saveAndFlush(second);

        recovery.recoverActiveBuckets();

        assertThat(locationState(second)).isEqualTo(LocationState.AVAILABLE);
        assertThat(zipEntries(path(second))).containsOnlyKeys(entry(mediaId), targetUnknown);
    }

    @Test
    void recoveryKeepsNonexistentReplicaMissing() throws IOException {
        BucketEntity bucket = activeBucket();
        BucketLocationEntity existing = location(bucket, disk1);
        BucketLocationEntity nonexistent = location(bucket, disk2);
        UUID mediaId = UUID.randomUUID();
        media(bucket, mediaId, CONTENT);
        writeZip(path(existing), entries(entry(mediaId), CONTENT));
        nonexistent.setState(LocationState.MISSING);
        bucketLocationRepository.saveAndFlush(nonexistent);

        recovery.recoverActiveBuckets();

        assertThat(locationState(existing)).isEqualTo(LocationState.AVAILABLE);
        assertThat(locationState(nonexistent)).isEqualTo(LocationState.MISSING);
        assertThat(path(nonexistent)).doesNotExist();
    }

    @Test
    void checksumMismatchWithoutValidSourceFailsStartupAndMarksReplicaCorrupt() throws IOException {
        BucketEntity bucket = activeBucket();
        BucketLocationEntity location = location(bucket, disk1);
        UUID mediaId = UUID.randomUUID();
        media(bucket, mediaId, CONTENT);
        writeZip(path(location), entries(entry(mediaId), OTHER_CONTENT));

        assertThatIllegalStateException()
                .isThrownBy(recovery::recoverActiveBuckets)
                .withMessageContaining(bucket.getId().toString())
                .withMessageContaining("disk1");

        assertThat(bucketRepository.findById(bucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.ACTIVE);
        assertThat(locationState(location)).isEqualTo(LocationState.CORRUPT);
        assertThat(zipEntries(path(location))).containsOnlyKeys(entry(mediaId));
    }

    @Test
    void knownMediaMissingFromEveryReplicaFailsStartup() throws IOException {
        BucketEntity bucket = activeBucket();
        BucketLocationEntity location = location(bucket, disk1);
        UUID mediaId = UUID.randomUUID();
        media(bucket, mediaId, CONTENT);
        String unknown = entry(UUID.randomUUID());
        writeZip(path(location), entries(unknown, CONTENT));

        assertThatIllegalStateException()
                .isThrownBy(recovery::recoverActiveBuckets)
                .withMessageContaining(bucket.getId().toString());

        assertThat(locationState(location)).isEqualTo(LocationState.CORRUPT);
        assertThat(zipEntries(path(location))).containsOnlyKeys(unknown);
    }

    @Test
    void recoveryUsesPreReadySingletonLifecycle() {
        assertThat(SmartInitializingSingleton.class.isAssignableFrom(ZipRecoveryService.class)).isTrue();
    }

    @Test
    void recoveryLocksEachBucketArchive() throws IOException {
        BucketEntity bucket = activeBucket();
        BucketLocationEntity location = location(bucket, disk1);
        writeZip(path(location), Map.of());

        recovery.recoverActiveBuckets();

        verify(archiveLockManager).withArchiveLock(eq(ARCHIVE_ID), any());
    }

    @Test
    void skipsActiveBucketWithOpenManagerStreams() throws IOException {
        BucketEntity bucket = activeBucket();
        BucketLocationEntity location = location(bucket, disk1);
        String unknown = entry(UUID.randomUUID());
        writeZip(path(location), entries(unknown, CONTENT));
        when(activeBucketManager.hasOpenStreams(bucket.getId())).thenReturn(true);

        recovery.recoverActiveBuckets();

        assertThat(bucketRepository.findById(bucket.getId())).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.ACTIVE);
        assertThat(bucketRepository.findById(bucket.getId())).get()
                .extracting(BucketEntity::getSealedAt).isNull();
    }

    private BucketEntity activeBucket() {
        BucketEntity bucket = new BucketEntity();
        bucket.setId(UUID.randomUUID());
        bucket.setArchiveId(ARCHIVE_ID);
        bucket.setState(BucketState.ACTIVE);
        bucket.setMediaCount(0L);
        bucket.setSize(0L);
        bucket.setCreatedAt(LocalDateTime.of(2026, 1, 1, 0, 0));
        bucket.setLastWriteAt(bucket.getCreatedAt());
        return bucketRepository.saveAndFlush(bucket);
    }

    private BucketLocationEntity location(BucketEntity bucket, StorageService storage) {
        BucketLocationEntity location = new BucketLocationEntity();
        location.setId(new LocationId(bucket.getId(), storage.getStorage().getName()));
        location.setArchiveId(ARCHIVE_ID);
        location.setFilePath(FilePathStrategy.archiveFilePath(bucket.getId(), 2));
        location.setState(LocationState.AVAILABLE);
        location.setLastCheckedAt(LocalDateTime.of(2026, 1, 1, 0, 0));
        return bucketLocationRepository.saveAndFlush(location);
    }

    private void media(BucketEntity bucket, UUID mediaId, byte[] bytes) {
        MediaEntity media = new MediaEntity();
        media.setId(mediaId);
        media.setArchiveId(ARCHIVE_ID);
        media.setType(MediaType.IMAGE);
        media.setLength((long) bytes.length);
        media.setChecksum(Checksums.sha256(bytes));
        media.setStorageMode(StorageMode.ZIP);
        media.setBucketId(bucket.getId());
        media.setCreatedAt(LocalDateTime.of(2026, 1, 1, 0, 0));
        mediaRepository.saveAndFlush(media);
    }

    private LocationState locationState(BucketLocationEntity location) {
        return bucketLocationRepository.findById(location.getId()).orElseThrow().getState();
    }

    private Path path(BucketLocationEntity location) {
        StorageService storage = location.getId().getStorageName().equals("disk1") ? disk1 : disk2;
        return storage.file(location.getFilePath()).toPath();
    }

    private static String entry(UUID id) {
        return FilePathStrategy.entryName(id);
    }

    private static Map<String, byte[]> entries(String name, byte[] content) {
        Map<String, byte[]> entries = new LinkedHashMap<>();
        entries.put(name, content);
        return entries;
    }

    private static Map<String, byte[]> entries(String firstName, byte[] firstContent,
                                               String secondName, byte[] secondContent) {
        Map<String, byte[]> entries = entries(firstName, firstContent);
        entries.put(secondName, secondContent);
        return entries;
    }

    private static void writeZip(Path path, Map<String, byte[]> entries) throws IOException {
        Files.createDirectories(path.getParent());
        try (ZipArchiveOutputStream output = new ZipArchiveOutputStream(Files.newOutputStream(path))) {
            for (Map.Entry<String, byte[]> entry : entries.entrySet()) {
                output.putArchiveEntry(new ZipArchiveEntry(entry.getKey()));
                output.write(entry.getValue());
                output.closeArchiveEntry();
            }
        }
    }

    private static void writeCrashedZip(Path path, Map<String, byte[]> completeEntries,
                                        String tailName, byte[] tailContent) throws IOException {
        Files.createDirectories(path.getParent());
        OutputStream file = Files.newOutputStream(path);
        ZipArchiveOutputStream output = new ZipArchiveOutputStream(file);
        for (Map.Entry<String, byte[]> entry : completeEntries.entrySet()) {
            output.putArchiveEntry(new ZipArchiveEntry(entry.getKey()));
            output.write(entry.getValue());
            output.closeArchiveEntry();
        }
        output.putArchiveEntry(new ZipArchiveEntry(tailName));
        output.write(tailContent, 0, Math.max(1, tailContent.length / 3));
        output.flush();
        file.close();
    }

    private static Map<String, byte[]> zipEntries(Path path) throws IOException {
        Map<String, byte[]> entries = new LinkedHashMap<>();
        try (InputStream file = Files.newInputStream(path);
             ZipArchiveInputStream input = new ZipArchiveInputStream(file)) {
            ZipArchiveEntry entry;
            while ((entry = input.getNextEntry()) != null) {
                entries.put(entry.getName(), input.readAllBytes());
            }
        }
        return entries;
    }

    @TestConfiguration
    static class ClockConfiguration {

        @Bean
        Clock clock() {
            return Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC);
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @EntityScan(basePackageClasses = MediaEntity.class)
    @EnableJpaRepositories(basePackageClasses = MediaRepository.class)
    static class JpaTestConfiguration {
    }
}
