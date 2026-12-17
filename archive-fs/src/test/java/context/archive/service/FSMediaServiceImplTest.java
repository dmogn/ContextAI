package context.archive.service;

import context.archive.compress.in.InputNaturalOrderIterator;
import context.archive.config.ArchiveConfig;
import context.archive.config.ArchiveFsLifecycleConfiguration;
import context.archive.config.ConfigArchive;
import context.archive.model.Bucket;
import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.BucketState;
import context.archive.model.LocationId;
import context.archive.model.LocationState;
import context.archive.model.Media;
import context.archive.model.MediaEntity;
import context.archive.model.MediaLocationEntity;
import context.archive.model.MediaType;
import context.archive.model.Storage;
import context.archive.model.StorageMode;
import context.archive.repository.BucketLocationRepository;
import context.archive.repository.BucketRepository;
import context.archive.repository.MediaLocationRepository;
import context.archive.repository.MediaRepository;
import context.archive.service.bucket.ActiveBucketManager;
import context.archive.service.bucket.ZipRecoveryService;
import context.archive.service.io.Checksums;
import context.archive.service.io.FilePathStrategy;
import context.archive.service.io.StorageRegistry;
import context.archive.service.io.StorageService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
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
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.when;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.flyway.enabled=true",
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.datasource.url=jdbc:h2:mem:archive_media;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
})
@ContextConfiguration(classes = FSMediaServiceImplTest.JpaTestConfiguration.class)
@Import({ArchiveConfig.class, ArchiveFsLifecycleConfiguration.class, MediaMapper.class, ArchiveLockManager.class,
        ReplicaManager.class, ActiveBucketManager.class, FSMediaServiceImpl.class, ZipRecoveryService.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class FSMediaServiceImplTest {

    private static final UUID ARCHIVE_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private static final byte[] CONTENT = "archive-content".getBytes(UTF_8);
    private static final byte[] OTHER_CONTENT = "other-content".getBytes(UTF_8);
    private static final byte[] LARGE_CONTENT = new byte[256 * 1024 + 1];

    @TempDir
    private Path root;

    @Autowired
    private ArchiveConfig archiveConfig;
    @Autowired
    private MediaRepository mediaRepository;
    @Autowired
    private MediaLocationRepository mediaLocationRepository;
    @MockitoSpyBean
    private BucketRepository bucketRepository;
    @Autowired
    private BucketLocationRepository bucketLocationRepository;
    @Autowired
    private ActiveBucketManager activeBucketManager;
    @Autowired
    private ZipRecoveryService zipRecoveryService;
    @Autowired
    private FSMediaServiceImpl service;
    @Autowired
    private ReplicaManager replicaManager;
    @Autowired
    private PlatformTransactionManager transactionManager;
    @Autowired
    private ArchiveLockManager archiveLockManager;
    @Autowired
    private Clock clock;

    @MockitoBean
    private StorageRegistry storageRegistry;

    private RecordingStorageService disk1;
    private RecordingStorageService disk2;

    @BeforeEach
    void setUp() {
        activeBucketManager.closeAll();
        archiveConfig.setSizeLimitForInlineText(64 * 1024);
        archiveConfig.setSizeLimitForSeparatedFile(256 * 1024);
        archiveConfig.setSizeLimitForArchive(256 * 1024 * 1024);
        archiveConfig.setCountLimitForArchive(16 * 1024);
        mediaLocationRepository.deleteAll();
        bucketLocationRepository.deleteAll();
        mediaRepository.deleteAll();
        bucketRepository.deleteAll();
        archiveConfig.getArchives().clear();
        archiveConfig.getArchives().add(archive(false));

        disk1 = new RecordingStorageService(storage("disk1"));
        disk2 = new RecordingStorageService(storage("disk2"));
        lenient().when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), anyInt(), anyLong()))
                .thenAnswer(invocation -> invocation.getArgument(1, Integer.class) == 1
                        ? List.of(disk1)
                        : List.of(disk1, disk2));
        lenient().when(storageRegistry.storage(eq(ARCHIVE_ID), anyString()))
                .thenAnswer(invocation -> invocation.getArgument(1, String.class).equals("disk1") ? disk1 : disk2);
    }

    @Test
    void storesSmallTextInline() {
        Media media = Media.builder().type(MediaType.PLAIN_TEXT).build();
        byte[] content = "привет".getBytes(UTF_8);

        service.saveContent(ARCHIVE_ID, media, content);

        assertThat(service.getContent(media.getId())).isEqualTo(content);
        assertThat(mediaRepository.findById(media.getId())).get()
                .extracting(MediaEntity::getStorageMode).isEqualTo(StorageMode.INLINE);
    }

    @ParameterizedTest
    @EnumSource(value = MediaType.class, names = {"PLAIN_TEXT", "FORMATTED_TEXT", "CODE"})
    void rejectsInvalidUtf8Text(MediaType type) {
        Media media = Media.builder().type(type).build();

        assertThatIllegalArgumentException()
                .isThrownBy(() -> service.saveContent(ARCHIVE_ID, media, new byte[]{(byte) 0xc3, 0x28}));
        assertThat(mediaRepository.count()).isZero();
    }

    @Test
    void storesLargeBinaryAsSeparateFile() {
        Media media = Media.builder().type(MediaType.COMPLEX).build();

        service.saveContent(ARCHIVE_ID, media, LARGE_CONTENT);

        MediaEntity entity = mediaRepository.findById(media.getId()).orElseThrow();
        assertThat(entity.getStorageMode()).isEqualTo(StorageMode.FILE);
        assertThat(entity.getBodyText()).isNull();
        assertThat(service.getContent(media.getId())).isEqualTo(LARGE_CONTENT);
        MediaLocationEntity location = mediaLocationRepository
                .findById(new LocationId(media.getId(), "disk1")).orElseThrow();
        assertThat(location.getState()).isEqualTo(LocationState.AVAILABLE);
        assertThat(root.resolve("disk1").resolve(location.getFilePath())).hasBinaryContent(LARGE_CONTENT);
        assertThat(location.getFilePath()).endsWith(".bin");
    }

    @Test
    void savingSameUuidAndContentIsIdempotent() {
        Media media = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, media, LARGE_CONTENT);
        MediaEntity before = mediaRepository.findById(media.getId()).orElseThrow();

        service.saveContent(ARCHIVE_ID, media, LARGE_CONTENT);

        assertThat(mediaRepository.count()).isOne();
        assertThat(mediaLocationRepository.count()).isOne();
        assertThat(mediaRepository.findById(media.getId()).orElseThrow().getCreatedAt())
                .isEqualTo(before.getCreatedAt());
        assertThat(service.getContent(media.getId())).isEqualTo(LARGE_CONTENT);
    }

    @Test
    void concurrentSameUuidAndContentCallsAreIdempotent() throws Exception {
        UUID mediaId = UUID.randomUUID();
        List<Future<byte[]>> calls = concurrentSaves(mediaId, ignored -> CONTENT, 12);

        for (Future<byte[]> call : calls) {
            assertThatCode(() -> call.get(30, SECONDS)).doesNotThrowAnyException();
        }

        assertThat(mediaRepository.count()).isOne();
        assertThat(mediaRepository.findById(mediaId)).isPresent();
    }

    @Test
    void concurrentSameUuidWithDifferentContentHasOneWinnerAndImmutableFailures() throws Exception {
        for (int round = 0; round < 5; round++) {
            UUID mediaId = UUID.randomUUID();
            List<Future<byte[]>> calls = concurrentSaves(mediaId,
                    index -> ("content-" + index).getBytes(UTF_8), 12);
            List<byte[]> successes = new ArrayList<>();
            List<Throwable> failures = new ArrayList<>();

            for (Future<byte[]> call : calls) {
                try {
                    successes.add(call.get(30, SECONDS));
                } catch (ExecutionException e) {
                    failures.add(e.getCause());
                }
            }

            assertThat(successes).hasSize(1);
            assertThat(failures).hasSize(calls.size() - 1)
                    .allSatisfy(failure -> assertThat(failure)
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessage("Media content is immutable: " + mediaId));
            assertThat(mediaRepository.count()).isEqualTo(round + 1L);
            assertThat(mediaRepository.findById(mediaId).orElseThrow().getChecksum())
                    .isEqualTo(Checksums.sha256(successes.get(0)));
        }
    }

    @Test
    void rejectsSameUuidWithDifferentContent() {
        Media media = Media.builder().type(MediaType.PLAIN_TEXT).build();
        service.saveContent(ARCHIVE_ID, media, CONTENT);

        assertThatIllegalArgumentException()
                .isThrownBy(() -> service.saveContent(ARCHIVE_ID, media, OTHER_CONTENT));
        assertThat(service.getContent(media.getId())).isEqualTo(CONTENT);
    }

    @Test
    void findByIdMapsPersistedMetadata() {
        LocalDateTime createdAt = LocalDateTime.of(2026, 1, 2, 3, 4, 5);
        Media media = Media.builder()
                .type(MediaType.PLAIN_TEXT)
                .originalSourceType("telegram")
                .originalSourcePath("channel/message")
                .originalId("42")
                .createdAt(createdAt)
                .build();
        service.saveContent(ARCHIVE_ID, media, CONTENT);

        Media found = service.findById(media.getId()).orElseThrow();

        assertThat(found.getId()).isEqualTo(media.getId());
        assertThat(found.getType()).isEqualTo(MediaType.PLAIN_TEXT);
        assertThat(found.getLength()).isEqualTo(CONTENT.length);
        assertThat(found.getChecksum()).isEqualTo(media.getChecksum());
        assertThat(found.getOriginalSourceType()).isEqualTo("telegram");
        assertThat(found.getOriginalSourcePath()).isEqualTo("channel/message");
        assertThat(found.getOriginalId()).isEqualTo("42");
        assertThat(found.getBodyText()).isEqualTo(new String(CONTENT, UTF_8));
        assertThat(found.getCreatedAt()).isEqualTo(createdAt);
    }

    @Test
    void updateMetadataDoesNotChangeImmutableContent() {
        archiveConfig.getArchives().set(0, archive(true));
        Media media = Media.builder().type(MediaType.COMPLEX).createdAt(LocalDateTime.now()).build();
        service.saveContent(ARCHIVE_ID, media, LARGE_CONTENT);
        MediaEntity before = mediaRepository.findById(media.getId()).orElseThrow();
        List<MediaLocationEntity> locationsBefore = mediaLocationRepository
                .findByIdObjectIdOrderByIdStorageNameAsc(media.getId());
        Media update = Media.builder()
                .id(media.getId())
                .type(MediaType.CODE)
                .length(999L)
                .checksum("0".repeat(64))
                .bodyText("replacement")
                .createdAt(before.getCreatedAt().plusDays(1))
                .originalSourceType("web")
                .originalSourcePath("https://example.test/source")
                .originalId("new-id")
                .build();

        service.updateMetadata(update);

        MediaEntity after = mediaRepository.findById(media.getId()).orElseThrow();
        assertThat(after.getType()).isEqualTo(MediaType.CODE);
        assertThat(after.getOriginalSourceType()).isEqualTo("web");
        assertThat(after.getOriginalSourcePath()).isEqualTo("https://example.test/source");
        assertThat(after.getOriginalId()).isEqualTo("new-id");
        assertThat(after.getArchiveId()).isEqualTo(before.getArchiveId());
        assertThat(after.getStorageMode()).isEqualTo(before.getStorageMode());
        assertThat(after.getLength()).isEqualTo(before.getLength());
        assertThat(after.getChecksum()).isEqualTo(before.getChecksum());
        assertThat(after.getBodyText()).isEqualTo(before.getBodyText());
        assertThat(after.getCreatedAt()).isEqualTo(before.getCreatedAt());
        assertThat(mediaLocationRepository.findByIdObjectIdOrderByIdStorageNameAsc(media.getId()))
                .usingRecursiveComparison().isEqualTo(locationsBefore);
        assertThat(locationsBefore).hasSize(2);
        assertThat(service.getContent(media.getId())).isEqualTo(LARGE_CONTENT);
    }

    @Test
    void rejectsMissingArchive() {
        Media media = Media.builder().type(MediaType.PLAIN_TEXT).build();

        assertThatIllegalArgumentException()
                .isThrownBy(() -> service.saveContent(UUID.randomUUID(), media, CONTENT));
        assertThat(mediaRepository.count()).isZero();
    }

    @Test
    void savesAvailableReplicaWhenMirrorWriteFails() {
        archiveConfig.getArchives().set(0, archive(true));
        StorageService failingDisk = failingStorage("disk2");
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(2), anyLong()))
                .thenReturn(List.of(disk1, failingDisk));
        Media media = Media.builder().type(MediaType.COMPLEX).build();

        service.saveContent(ARCHIVE_ID, media, LARGE_CONTENT);

        assertThat(service.getContent(media.getId())).isEqualTo(LARGE_CONTENT);
        assertThat(mediaLocationRepository.findById(new LocationId(media.getId(), "disk1")))
                .get().extracting(MediaLocationEntity::getState).isEqualTo(LocationState.AVAILABLE);
        assertThat(mediaLocationRepository.findById(new LocationId(media.getId(), "disk2")))
                .get().extracting(MediaLocationEntity::getState).isEqualTo(LocationState.MISSING);
    }

    @Test
    void rejectsSaveWhenEveryReplicaWriteFails() {
        archiveConfig.getArchives().set(0, archive(true));
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(2), anyLong()))
                .thenReturn(List.of(failingStorage("disk1"), failingStorage("disk2")));
        Media media = Media.builder().type(MediaType.COMPLEX).build();

        assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID, media, LARGE_CONTENT))
                .isInstanceOf(UncheckedIOException.class)
                .hasMessageContaining(media.getId().toString());
        assertThat(mediaRepository.findById(media.getId())).isEmpty();
        assertThat(mediaLocationRepository.count()).isZero();
    }

    @Test
    void readsAvailableLocationsRoundRobin() {
        archiveConfig.getArchives().set(0, archive(true));
        Media media = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, media, LARGE_CONTENT);

        assertThat(service.getContent(media.getId())).isEqualTo(LARGE_CONTENT);
        assertThat(service.getContent(media.getId())).isEqualTo(LARGE_CONTENT);

        assertThat(disk1.reads.get()).isOne();
        assertThat(disk2.reads.get()).isOne();
    }

    @Test
    void checksumFailureMarksLocationCorruptAndFallsBack() throws IOException {
        archiveConfig.getArchives().set(0, archive(true));
        Media media = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, media, LARGE_CONTENT);
        service.getContent(media.getId());
        RecordingStorageService corruptDisk = disk1.reads.get() == 1 ? disk1 : disk2;
        String relativePath = FilePathStrategy.filePath(media.getId(), archiveConfig.getPathDepth());
        Files.write(root.resolve(corruptDisk.getStorage().getName()).resolve(relativePath), OTHER_CONTENT);
        service.getContent(media.getId());

        assertThat(service.getContent(media.getId())).isEqualTo(LARGE_CONTENT);

        assertThat(mediaLocationRepository.findById(new LocationId(media.getId(), corruptDisk.getStorage().getName())))
                .get().extracting(MediaLocationEntity::getState).isEqualTo(LocationState.CORRUPT);
        assertThat(mediaLocationRepository.findById(new LocationId(media.getId(), otherDisk(corruptDisk).getStorage().getName())))
                .get().extracting(MediaLocationEntity::getState).isEqualTo(LocationState.AVAILABLE);
    }

    @Test
    void verifiesInlineChecksumWhenEnabled() {
        Media media = Media.builder().type(MediaType.PLAIN_TEXT).build();
        service.saveContent(ARCHIVE_ID, media, CONTENT);
        MediaEntity entity = mediaRepository.findById(media.getId()).orElseThrow();
        entity.setBodyText("corrupted");
        mediaRepository.saveAndFlush(entity);

        assertThatIllegalStateException().isThrownBy(() -> service.getContent(media.getId()));
    }

    @Test
    void databaseFailureRollsBackMetadataAndLeavesFileOrphan() {
        Media media = Media.builder()
                .type(MediaType.COMPLEX)
                .originalSourceType("x".repeat(300))
                .build();
        UUID mediaId = UUID.randomUUID();
        media.setId(mediaId);

        assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID, media, LARGE_CONTENT))
                .isInstanceOf(RuntimeException.class);

        assertThat(mediaRepository.findById(mediaId)).isEmpty();
        assertThat(mediaLocationRepository.count()).isZero();
        assertThat(root.resolve("disk1").resolve(FilePathStrategy.filePath(mediaId, archiveConfig.getPathDepth())))
                .hasBinaryContent(LARGE_CONTENT);
    }

    @Test
    void closesActiveZipBeforeReadAndPreservesNaturalOrder() throws IOException {
        archiveConfig.setSizeLimitForInlineText(16);
        Media first = Media.builder().type(MediaType.PLAIN_TEXT).build();
        Media second = Media.builder().type(MediaType.PLAIN_TEXT).build();
        byte[] firstBytes = "first-medium-text".repeat(1024).getBytes(UTF_8);
        byte[] secondBytes = "second-medium-text".repeat(1024).getBytes(UTF_8);
        service.saveContent(ARCHIVE_ID, first, firstBytes);
        service.saveContent(ARCHIVE_ID, second, secondBytes);
        Bucket bucket = service.getMediaChannel(first).orElseThrow();

        assertThat(service.getContent(first.getId())).isEqualTo(firstBytes);
        BucketEntity sealed = bucketRepository.findById(bucket.getId()).orElseThrow();
        assertThat(sealed.getState()).isEqualTo(BucketState.SEALED);
        assertThat(sealed.getMediaCount()).isEqualTo(2L);
        assertThat(sealed.getSize()).isEqualTo(firstBytes.length + secondBytes.length);
        var iterator = service.mediaIteratorInNaturalOrder(bucket);
        assertThat(iterator).toIterable().extracting(pair -> pair.getFirst().getId())
                .containsExactly(first.getId(), second.getId());

        BucketLocationEntity location = bucketLocationRepository
                .findById(new LocationId(bucket.getId(), "disk1")).orElseThrow();
        Files.delete(root.resolve("disk1").resolve(location.getFilePath()));
    }

    @Test
    void iteratorChecksumFailureFallsBackWithoutDuplicatesAndMarksReplicaCorrupt() throws IOException {
        archiveConfig.getArchives().set(0, archive(true));
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        Media second = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        service.saveContent(ARCHIVE_ID, second, OTHER_CONTENT);
        UUID bucketId = mediaRepository.findById(first.getId()).orElseThrow().getBucketId();
        activeBucketManager.closeBucket(bucketId);
        BucketLocationEntity failing = replicaManager.readBucketLocations(bucketId).get(1);
        corruptZipEntry(failing, second.getId());
        Bucket bucket = service.getBucketMetadata(bucketId).orElseThrow();

        Iterator<org.springframework.data.util.Pair<Media, byte[]>> iterator =
                service.mediaIteratorInNaturalOrder(bucket);
        List<Media> iterated = new ArrayList<>();
        iterator.forEachRemaining(pair -> iterated.add(pair.getFirst()));

        assertThat(iterated).extracting(Media::getId).containsExactly(first.getId(), second.getId());
        assertThat(iterator.hasNext()).isFalse();
        assertThatThrownBy(iterator::next).isInstanceOf(NoSuchElementException.class);
        assertThat(bucketLocationRepository.findById(failing.getId())).get()
                .extracting(BucketLocationEntity::getState).isEqualTo(LocationState.CORRUPT);
    }

    @Test
    void iteratorSkipsOrphansOnIdenticalReplicasWithoutCorruptingLocations() throws IOException {
        archiveConfig.getArchives().set(0, archive(true));
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        Media second = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        service.saveContent(ARCHIVE_ID, second, OTHER_CONTENT);
        UUID bucketId = mediaRepository.findById(first.getId()).orElseThrow().getBucketId();
        activeBucketManager.closeBucket(bucketId);
        List<BucketLocationEntity> locations = replicaManager.readBucketLocations(bucketId);
        for (BucketLocationEntity location : locations) {
            List<Map.Entry<String, byte[]>> entries = readZipEntries(location);
            entries.add(1, Map.entry(FilePathStrategy.entryName(UUID.randomUUID()), CONTENT));
            writeZipEntries(location, entries);
        }
        Bucket bucket = service.getBucketMetadata(bucketId).orElseThrow();

        Iterator<org.springframework.data.util.Pair<Media, byte[]>> iterator =
                service.mediaIteratorInNaturalOrder(bucket);
        List<Media> iterated = new ArrayList<>();
        iterator.forEachRemaining(pair -> iterated.add(pair.getFirst()));

        assertThat(iterated).extracting(Media::getId).containsExactly(first.getId(), second.getId());
        assertThat(bucketLocationRepository.findByIdObjectIdOrderByIdStorageNameAsc(bucketId))
                .allSatisfy(location -> assertThat(location.getState()).isEqualTo(LocationState.AVAILABLE));
    }

    @Test
    void iteratorDuplicateKnownEntryFailsOverWithoutReturningMediaTwice() throws IOException {
        archiveConfig.getArchives().set(0, archive(true));
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        Media second = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        service.saveContent(ARCHIVE_ID, second, OTHER_CONTENT);
        UUID bucketId = mediaRepository.findById(first.getId()).orElseThrow().getBucketId();
        activeBucketManager.closeBucket(bucketId);
        BucketLocationEntity failing = replicaManager.readBucketLocations(bucketId).get(1);
        List<Map.Entry<String, byte[]>> entries = readZipEntries(failing);
        entries.add(1, Map.entry(FilePathStrategy.entryName(first.getId()), CONTENT));
        writeZipEntries(failing, entries);
        Bucket bucket = service.getBucketMetadata(bucketId).orElseThrow();

        Iterator<org.springframework.data.util.Pair<Media, byte[]>> iterator =
                service.mediaIteratorInNaturalOrder(bucket);
        List<Media> iterated = new ArrayList<>();
        iterator.forEachRemaining(pair -> iterated.add(pair.getFirst()));

        assertThat(iterated).extracting(Media::getId).containsExactly(first.getId(), second.getId());
        assertThat(bucketLocationRepository.findById(failing.getId())).get()
                .extracting(BucketLocationEntity::getState).isEqualTo(LocationState.CORRUPT);
    }

    @Test
    void iteratorCleanEofMissingFinalEntryFailsOverWithoutDuplicates() throws IOException {
        archiveConfig.getArchives().set(0, archive(true));
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        Media second = Media.builder().type(MediaType.COMPLEX).build();
        Media third = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        service.saveContent(ARCHIVE_ID, second, OTHER_CONTENT);
        service.saveContent(ARCHIVE_ID, third, CONTENT);
        UUID bucketId = mediaRepository.findById(first.getId()).orElseThrow().getBucketId();
        activeBucketManager.closeBucket(bucketId);
        BucketLocationEntity failing = replicaManager.readBucketLocations(bucketId).get(1);
        List<Map.Entry<String, byte[]>> entries = readZipEntries(failing);
        entries.removeIf(entry -> entry.getKey().equals(FilePathStrategy.entryName(third.getId())));
        writeZipEntries(failing, entries);
        Bucket bucket = service.getBucketMetadata(bucketId).orElseThrow();

        Iterator<org.springframework.data.util.Pair<Media, byte[]>> iterator =
                service.mediaIteratorInNaturalOrder(bucket);
        List<Media> iterated = new ArrayList<>();
        iterator.forEachRemaining(pair -> iterated.add(pair.getFirst()));

        assertThat(iterated).extracting(Media::getId)
                .containsExactly(first.getId(), second.getId(), third.getId());
        assertThat(iterator.hasNext()).isFalse();
        assertThat(bucketLocationRepository.findById(failing.getId())).get()
                .extracting(BucketLocationEntity::getState).isEqualTo(LocationState.CORRUPT);
    }

    @Test
    void iteratorMissingFirstEntryRejectsReplicaBeforeFailover() throws IOException {
        assertMissingEntryReplicaFailsOver(0);
    }

    @Test
    void iteratorMissingMiddleEntryRejectsReplicaBeforeFailover() throws IOException {
        assertMissingEntryReplicaFailsOver(1);
    }

    private void assertMissingEntryReplicaFailsOver(int missingIndex) throws IOException {
        archiveConfig.getArchives().set(0, archive(true));
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        Media second = Media.builder().type(MediaType.COMPLEX).build();
        Media third = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        service.saveContent(ARCHIVE_ID, second, OTHER_CONTENT);
        service.saveContent(ARCHIVE_ID, third, CONTENT);
        UUID bucketId = mediaRepository.findById(first.getId()).orElseThrow().getBucketId();
        activeBucketManager.closeBucket(bucketId);
        List<BucketLocationEntity> locations = replicaManager.readBucketLocations(bucketId);
        BucketLocationEntity healthy = locations.get(0);
        BucketLocationEntity failing = locations.get(1);
        List<Map.Entry<String, byte[]>> entries = readZipEntries(failing);
        entries.remove(missingIndex);
        writeZipEntries(failing, entries);
        Bucket bucket = service.getBucketMetadata(bucketId).orElseThrow();
        Iterator<org.springframework.data.util.Pair<Media, byte[]>> iterator =
                service.mediaIteratorInNaturalOrder(bucket);
        List<Media> iterated = new ArrayList<>();

        assertThatCode(() -> iterator.forEachRemaining(pair -> iterated.add(pair.getFirst())))
                .doesNotThrowAnyException();

        assertThat(iterated).extracting(Media::getId)
                .containsExactly(first.getId(), second.getId(), third.getId());
        assertThat(iterator.hasNext()).isFalse();
        assertThat(bucketLocationRepository.findById(failing.getId())).get()
                .extracting(BucketLocationEntity::getState).isEqualTo(LocationState.CORRUPT);
        assertThat(bucketLocationRepository.findById(healthy.getId())).get()
                .extracting(BucketLocationEntity::getState).isEqualTo(LocationState.AVAILABLE);
    }

    @Test
    void iteratorMidStreamIoFailureResumesAtNextPhysicalEntryOnHealthyReplica() throws IOException {
        archiveConfig.getArchives().set(0, archive(true));
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        Media second = Media.builder().type(MediaType.COMPLEX).build();
        Media third = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        service.saveContent(ARCHIVE_ID, second, OTHER_CONTENT);
        service.saveContent(ARCHIVE_ID, third, CONTENT);
        UUID bucketId = mediaRepository.findById(first.getId()).orElseThrow().getBucketId();
        activeBucketManager.closeBucket(bucketId);
        for (BucketLocationEntity location : replicaManager.readBucketLocations(bucketId)) {
            List<Map.Entry<String, byte[]>> entries = readZipEntries(location);
            entries.add(1, Map.entry(FilePathStrategy.entryName(UUID.randomUUID()), CONTENT));
            writeZipEntries(location, entries);
        }
        BucketLocationEntity failing = replicaManager.readBucketLocations(bucketId).get(1);
        Path failingPath = storageRegistry.storage(ARCHIVE_ID, failing.getId().getStorageName())
                .file(failing.getFilePath()).toPath();
        Bucket bucket = service.getBucketMetadata(bucketId).orElseThrow();
        Iterator<org.springframework.data.util.Pair<Media, byte[]>> iterator =
                service.mediaIteratorInNaturalOrder(bucket);

        assertThat(iterator.next().getFirst().getId()).isEqualTo(first.getId());
        Files.write(failingPath, new byte[]{0});
        List<Media> remaining = new ArrayList<>();
        iterator.forEachRemaining(pair -> remaining.add(pair.getFirst()));

        assertThat(remaining).extracting(Media::getId).containsExactly(second.getId(), third.getId());
        assertThat(iterator.hasNext()).isFalse();
        assertThat(bucketLocationRepository.findById(failing.getId())).get()
                .extracting(BucketLocationEntity::getState).isEqualTo(LocationState.CORRUPT);
    }

    @Test
    void closesZipAtCountLimitAndStartsNextBucket() {
        archiveConfig.setCountLimitForArchive(2);
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        Media second = Media.builder().type(MediaType.COMPLEX).build();
        Media third = Media.builder().type(MediaType.COMPLEX).build();

        service.saveContent(ARCHIVE_ID, first, CONTENT);
        service.saveContent(ARCHIVE_ID, second, OTHER_CONTENT);
        service.saveContent(ARCHIVE_ID, third, CONTENT);

        BucketEntity firstBucket = bucketRepository.findById(
                mediaRepository.findById(first.getId()).orElseThrow().getBucketId()).orElseThrow();
        BucketEntity secondBucket = bucketRepository.findById(
                mediaRepository.findById(third.getId()).orElseThrow().getBucketId()).orElseThrow();
        assertThat(firstBucket.getId()).isNotEqualTo(secondBucket.getId());
        assertThat(firstBucket.getState()).isEqualTo(BucketState.SEALED);
        assertThat(firstBucket.getMediaCount()).isEqualTo(2L);
        assertThat(firstBucket.getSize()).isEqualTo(CONTENT.length + OTHER_CONTENT.length);
        assertThat(secondBucket.getState()).isEqualTo(BucketState.ACTIVE);
        assertThat(service.getContent(third.getId())).isEqualTo(CONTENT);
    }

    @Test
    void closesZipWhenSizeLimitIsReached() {
        archiveConfig.setSizeLimitForArchive(CONTENT.length + OTHER_CONTENT.length);
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        Media second = Media.builder().type(MediaType.COMPLEX).build();

        service.saveContent(ARCHIVE_ID, first, CONTENT);
        service.saveContent(ARCHIVE_ID, second, OTHER_CONTENT);

        BucketEntity bucket = bucketRepository.findById(
                mediaRepository.findById(first.getId()).orElseThrow().getBucketId()).orElseThrow();
        assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);
        assertThat(bucket.getMediaCount()).isEqualTo(2L);
        assertThat(bucket.getSize()).isEqualTo(archiveConfig.getSizeLimitForArchive());
        assertThat(service.getContent(second.getId())).isEqualTo(OTHER_CONTENT);
    }

    @Test
    void returnsZipBucketMetadataWithoutClosingIt() {
        Media media = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, media, CONTENT);
        UUID bucketId = mediaRepository.findById(media.getId()).orElseThrow().getBucketId();

        Bucket byMedia = service.getMediaChannel(media).orElseThrow();
        Bucket byId = service.getBucketMetadata(bucketId).orElseThrow();

        assertThat(byMedia.getId()).isEqualTo(bucketId);
        assertThat(byId.getMediaCount()).isOne();
        assertThat(byId.getSize()).isEqualTo(CONTENT.length);
        assertThat(bucketRepository.findById(bucketId)).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.ACTIVE);
        assertThat(service.getBucketMetadata(UUID.randomUUID())).isEmpty();
    }

    @Test
    void preservesAvailableZipReplicaWhenMirrorOpenFails() {
        archiveConfig.getArchives().set(0, archive(true));
        StorageService failingDisk = failingArchiveStorage("disk2");
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(2), anyLong()))
                .thenReturn(List.of(disk1, failingDisk));
        when(storageRegistry.storage(ARCHIVE_ID, "disk2")).thenReturn(failingDisk);
        Media media = Media.builder().type(MediaType.COMPLEX).build();

        service.saveContent(ARCHIVE_ID, media, CONTENT);

        assertThat(service.getContent(media.getId())).isEqualTo(CONTENT);
        UUID bucketId = mediaRepository.findById(media.getId()).orElseThrow().getBucketId();
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk1")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.AVAILABLE);
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk2")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.MISSING);
    }

    @Test
    void rotationRollbackKeepsPreviousBucketPhysicallyAndLogicallySealed() {
        archiveConfig.setSizeLimitForArchive(CONTENT.length + 1L);
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        UUID firstBucketId = mediaRepository.findById(first.getId()).orElseThrow().getBucketId();
        Media invalid = Media.builder()
                .type(MediaType.COMPLEX)
                .originalSourceType("x".repeat(300))
                .build();

        assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID, invalid, OTHER_CONTENT))
                .isInstanceOf(RuntimeException.class);

        assertThat(bucketRepository.count()).isOne();
        assertThat(bucketRepository.findById(firstBucketId)).get().satisfies(bucket -> {
            assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);
            assertThat(bucket.getMediaCount()).isOne();
            assertThat(bucket.getSize()).isEqualTo(CONTENT.length);
            assertThat(bucket.getSealedAt()).isNotNull();
        });
        assertThat(bucketLocationRepository.findById(new LocationId(firstBucketId, "disk1")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.AVAILABLE);

        Media next = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, next, OTHER_CONTENT);
        UUID nextBucketId = mediaRepository.findById(next.getId()).orElseThrow().getBucketId();
        assertThat(nextBucketId).isNotEqualTo(firstBucketId);
        assertThat(bucketRepository.findById(firstBucketId)).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
        assertThat(service.getContent(first.getId())).isEqualTo(CONTENT);
        assertThat(service.getContent(next.getId())).isEqualTo(OTHER_CONTENT);
    }

    @Test
    void appendFailureDegradesOnlyFailedZipReplica() {
        archiveConfig.getArchives().set(0, archive(true));
        disk2.archiveFailure = ArchiveFailure.APPEND;
        Media media = Media.builder().type(MediaType.COMPLEX).build();

        service.saveContent(ARCHIVE_ID, media, CONTENT);

        UUID bucketId = mediaRepository.findById(media.getId()).orElseThrow().getBucketId();
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk1")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.AVAILABLE);
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk2")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.MISSING);
        assertThat(service.getContent(media.getId())).isEqualTo(CONTENT);
    }

    @Test
    void flushFailureAndRollbackDoNotReviveDegradedReplica() {
        archiveConfig.getArchives().set(0, archive(true));
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        UUID bucketId = mediaRepository.findById(first.getId()).orElseThrow().getBucketId();
        disk2.archiveFailure = ArchiveFailure.FLUSH;
        Media invalid = Media.builder()
                .type(MediaType.COMPLEX)
                .originalSourceType("x".repeat(300))
                .build();

        assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID, invalid, OTHER_CONTENT))
                .isInstanceOf(RuntimeException.class);

        assertThat(bucketRepository.findById(bucketId)).get().satisfies(bucket -> {
            assertThat(bucket.getState()).isEqualTo(BucketState.ACTIVE);
            assertThat(bucket.getMediaCount()).isOne();
            assertThat(bucket.getSize()).isEqualTo(CONTENT.length);
        });
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk1")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.AVAILABLE);
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk2")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.MISSING);

        Media next = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, next, OTHER_CONTENT);
        assertThat(bucketRepository.findById(bucketId)).get()
                .extracting(BucketEntity::getMediaCount).isEqualTo(2L);
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk2")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.MISSING);
        assertThat(service.getContent(first.getId())).isEqualTo(CONTENT);
        assertThat(service.getContent(next.getId())).isEqualTo(OTHER_CONTENT);
    }

    @Test
    void closeFailureMarksReplicaMissingAndReadsAvailableReplica() {
        archiveConfig.getArchives().set(0, archive(true));
        Media media = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, media, CONTENT);
        UUID bucketId = mediaRepository.findById(media.getId()).orElseThrow().getBucketId();
        disk2.archiveFailure = ArchiveFailure.CLOSE;

        assertThat(service.getContent(media.getId())).isEqualTo(CONTENT);

        assertThat(bucketRepository.findById(bucketId)).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk1")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.AVAILABLE);
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk2")))
                .get().extracting(BucketLocationEntity::getState).isEqualTo(LocationState.MISSING);

        disk2.archiveFailure = null;
        activeBucketManager.closeBucket(bucketId);
        assertThat(activeBucketManager.hasOpenStreams(bucketId)).isFalse();
    }

    @Test
    void reconciliationFailureReachesSaveContentWithoutLeakingAcrossCallsOrThreads() throws Exception {
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        UUID bucketId = mediaRepository.findById(first.getId()).orElseThrow().getBucketId();
        AtomicInteger saves = new AtomicInteger();
        doAnswer(invocation -> {
            BucketEntity bucket = invocation.getArgument(0);
            if (bucket.getId().equals(bucketId) && saves.incrementAndGet() == 2) {
                throw new IllegalStateException("Injected reconciliation failure");
            }
            return invocation.getArgument(0);
        }).when(bucketRepository).save(org.mockito.ArgumentMatchers.any(BucketEntity.class));
        Media invalid = Media.builder()
                .type(MediaType.COMPLEX)
                .originalSourceType("x".repeat(300))
                .build();

        assertThatIllegalStateException()
                .isThrownBy(() -> service.saveContent(ARCHIVE_ID, invalid, OTHER_CONTENT))
                .withMessage("Cannot reconcile bucket " + bucketId
                        + " after rollback; physical and database states may differ");

        Media successfulAfterFailure = Media.builder().type(MediaType.COMPLEX).build();
        assertThatCode(() -> service.saveContent(ARCHIVE_ID, successfulAfterFailure, OTHER_CONTENT))
                .doesNotThrowAnyException();
        Media ordinaryRollback = Media.builder()
                .type(MediaType.COMPLEX)
                .originalSourceType("x".repeat(300))
                .build();
        assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID, ordinaryRollback, CONTENT))
                .isInstanceOf(RuntimeException.class)
                .hasMessageNotContaining("Cannot reconcile bucket");

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> otherThread = executor.submit(() -> {
                Media otherSuccess = Media.builder().type(MediaType.COMPLEX).build();
                service.saveContent(ARCHIVE_ID, otherSuccess, CONTENT);
                Media otherRollback = Media.builder()
                        .type(MediaType.COMPLEX)
                        .originalSourceType("x".repeat(300))
                        .build();
                assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID, otherRollback, OTHER_CONTENT))
                        .isInstanceOf(RuntimeException.class)
                        .hasMessageNotContaining("Cannot reconcile bucket");
            });
            assertThatCode(() -> otherThread.get(30, SECONDS)).doesNotThrowAnyException();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void databaseRollbackDoesNotAdvanceActiveZipCounts() {
        Media invalidBeforeCreate = Media.builder()
                .type(MediaType.COMPLEX)
                .originalSourceType("x".repeat(300))
                .build();

        assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID, invalidBeforeCreate, CONTENT))
                .isInstanceOf(RuntimeException.class);
        assertThat(mediaRepository.count()).isZero();
        assertThat(bucketRepository.count()).isZero();

        Media first = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        Media invalidExisting = Media.builder()
                .type(MediaType.COMPLEX)
                .originalSourceType("x".repeat(300))
                .build();
        assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID, invalidExisting, OTHER_CONTENT))
                .isInstanceOf(RuntimeException.class);
        Media second = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, second, OTHER_CONTENT);

        assertThat(mediaRepository.count()).isEqualTo(2L);
        assertThat(bucketRepository.count()).isOne();
        BucketEntity bucket = bucketRepository.findAll().get(0);
        assertThat(bucket.getMediaCount()).isEqualTo(2L);
        assertThat(bucket.getSize()).isEqualTo(CONTENT.length + OTHER_CONTENT.length);
        assertThat(service.getContent(first.getId())).isEqualTo(CONTENT);
        assertThat(service.getContent(second.getId())).isEqualTo(OTHER_CONTENT);
    }

    @Test
    void allReplicaCloseFailureDuringRollbackStaysActiveAndRecoversCommittedMedia() {
        archiveConfig.getArchives().set(0, archive(true));
        Media committed = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, committed, CONTENT);
        UUID bucketId = mediaRepository.findById(committed.getId()).orElseThrow().getBucketId();
        disk1.archiveFailure = ArchiveFailure.CLOSE;
        disk2.archiveFailure = ArchiveFailure.CLOSE;
        doAnswer(invocation -> {
            org.mockito.Mockito.reset(bucketRepository);
            throw new IllegalStateException("Injected append persistence failure");
        }).when(bucketRepository).save(org.mockito.ArgumentMatchers.argThat(
                bucket -> bucket.getId().equals(bucketId)));
        Media rolledBack = Media.builder().type(MediaType.COMPLEX).build();

        assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID, rolledBack, OTHER_CONTENT))
                .isInstanceOf(RuntimeException.class);
        disk1.archiveFailure = null;
        disk2.archiveFailure = null;

        assertThat(bucketRepository.findById(bucketId)).get().satisfies(bucket -> {
            assertThat(bucket.getState()).isEqualTo(BucketState.ACTIVE);
            assertThat(bucket.getSealedAt()).isNull();
            assertThat(bucket.getMediaCount()).isOne();
        });
        assertThat(activeBucketManager.hasOpenStreams(bucketId)).isTrue();
        assertThat(mediaRepository.findAll()).extracting(MediaEntity::getId).containsExactly(committed.getId());

        activeBucketManager.closeBucket(bucketId);
        assertThat(activeBucketManager.hasOpenStreams(bucketId)).isFalse();
        assertThat(bucketRepository.findById(bucketId)).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.ACTIVE);

        zipRecoveryService.recoverActiveBuckets();

        assertThat(bucketRepository.findById(bucketId)).get().satisfies(bucket -> {
            assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);
            assertThat(bucket.getSealedAt()).isNotNull();
            assertThat(bucket.getMediaCount()).isOne();
        });
        assertThat(service.getContent(committed.getId())).isEqualTo(CONTENT);
    }

    @Test
    void restartAfterAllFailedRollbackRecoversExistingMissingLocationsWithoutPendingCleanup() {
        archiveConfig.getArchives().set(0, archive(true));
        Media committed = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, committed, CONTENT);
        UUID bucketId = mediaRepository.findById(committed.getId()).orElseThrow().getBucketId();
        disk1.archiveFailure = ArchiveFailure.CLOSE;
        disk2.archiveFailure = ArchiveFailure.CLOSE;
        doAnswer(invocation -> {
            org.mockito.Mockito.reset(bucketRepository);
            throw new IllegalStateException("Injected append persistence failure");
        }).when(bucketRepository).save(org.mockito.ArgumentMatchers.argThat(
                bucket -> bucket.getId().equals(bucketId)));

        assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID,
                Media.builder().type(MediaType.COMPLEX).build(), OTHER_CONTENT))
                .isInstanceOf(RuntimeException.class);
        disk1.archiveFailure = null;
        disk2.archiveFailure = null;
        assertThat(bucketRepository.findById(bucketId)).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.ACTIVE);
        assertThat(bucketLocationRepository.findByIdObjectIdOrderByIdStorageNameAsc(bucketId))
                .allSatisfy(location -> {
                    assertThat(location.getState()).isEqualTo(LocationState.MISSING);
                    assertThat(Files.exists(storageRegistry.storage(ARCHIVE_ID, location.getId().getStorageName())
                            .file(location.getFilePath()).toPath())).isTrue();
                });

        ActiveBucketManager restartedManager = new ActiveBucketManager(archiveConfig, bucketRepository,
                bucketLocationRepository, storageRegistry, transactionManager, archiveLockManager, clock);
        ZipRecoveryService restartedRecovery = new ZipRecoveryService(archiveConfig, bucketRepository,
                bucketLocationRepository, mediaRepository, storageRegistry, restartedManager, archiveLockManager, clock);
        assertThatCode(restartedRecovery::recoverActiveBuckets).doesNotThrowAnyException();

        assertThat(activeBucketManager.hasOpenStreams(bucketId)).isTrue();
        assertThat(bucketRepository.findById(bucketId)).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
        assertThat(bucketLocationRepository.findByIdObjectIdOrderByIdStorageNameAsc(bucketId))
                .allSatisfy(location -> assertThat(location.getState()).isEqualTo(LocationState.AVAILABLE));
        FSMediaServiceImpl restartedService = new FSMediaServiceImpl(archiveConfig, mediaRepository,
                mediaLocationRepository, bucketRepository, new MediaMapper(), archiveLockManager, replicaManager,
                restartedManager, transactionManager);
        assertThat(restartedService.getContent(committed.getId())).isEqualTo(CONTENT);
    }

    @Test
    void repeatedRollbacksReservePhysicalEntriesAgainstMaxSize() {
        long maxSize = 1500L;
        Storage boundedStorage = new Storage("disk1", root.resolve("disk1").toString(), maxSize);
        disk1 = new RecordingStorageService(boundedStorage);
        archiveConfig.getArchives().get(0).getStorages().clear();
        archiveConfig.getArchives().get(0).getStorages().add(boundedStorage);
        StorageRegistry realRegistry = new StorageRegistry(archiveConfig);
        when(storageRegistry.selectWriteStorages(eq(ARCHIVE_ID), eq(1), anyLong()))
                .thenAnswer(invocation -> realRegistry.selectWriteStorages(
                        invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2)));
        Media first = Media.builder().type(MediaType.COMPLEX).build();
        service.saveContent(ARCHIVE_ID, first, CONTENT);
        UUID bucketId = mediaRepository.findById(first.getId()).orElseThrow().getBucketId();

        for (int i = 0; i < 12; i++) {
            Media invalid = Media.builder()
                    .type(MediaType.COMPLEX)
                    .originalSourceType("x".repeat(300))
                    .build();
            assertThatThrownBy(() -> service.saveContent(ARCHIVE_ID, invalid, OTHER_CONTENT))
                    .isInstanceOf(RuntimeException.class);
            assertThat(disk1.usedBytes()).isLessThanOrEqualTo(maxSize);
        }

        assertThat(bucketRepository.findById(bucketId)).get()
                .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
        assertThat(bucketLocationRepository.findById(new LocationId(bucketId, "disk1"))).get()
                .extracting(BucketLocationEntity::getState).isEqualTo(LocationState.AVAILABLE);
        assertThat(disk1.usedBytes()).isLessThanOrEqualTo(maxSize);
        assertThat(service.getContent(first.getId())).isEqualTo(CONTENT);
    }

    @Test
    void iteratorClosesArchiveWhenInitializationFails() {
        MediaRepository failingRepository = org.mockito.Mockito.mock(MediaRepository.class);
        when(failingRepository.findByBucketIdOrderById(org.mockito.ArgumentMatchers.any()))
                .thenThrow(new IllegalStateException("Injected metadata failure"));
        AtomicInteger closes = new AtomicInteger();
        InputNaturalOrderIterator input = new InputNaturalOrderIterator() {
            @Override
            public Optional<org.springframework.data.util.Pair<String, byte[]>> next() {
                return Optional.empty();
            }

            @Override
            public void close() {
                closes.incrementAndGet();
            }
        };
        Bucket bucket = Bucket.builder().id(UUID.randomUUID()).build();

        assertThatIllegalStateException()
                .isThrownBy(() -> new FSBucketNOIterator(bucket, failingRepository, new MediaMapper(), input));
        assertThat(closes).hasValue(1);
    }

    @Test
    void iteratorExhaustionClosesInputAndReleasesIteratorArchiveLock() {
        MediaRepository emptyRepository = org.mockito.Mockito.mock(MediaRepository.class);
        when(emptyRepository.findByBucketIdOrderById(org.mockito.ArgumentMatchers.any())).thenReturn(List.of());
        AtomicInteger closes = new AtomicInteger();
        InputNaturalOrderIterator input = new InputNaturalOrderIterator() {
            @Override
            public Optional<org.springframework.data.util.Pair<String, byte[]>> next() {
                return Optional.empty();
            }

            @Override
            public void close() {
                closes.incrementAndGet();
            }
        };
        ArchiveLockManager locks = new ArchiveLockManager();
        FSBucketNOIterator iterator = new FSBucketNOIterator(
                Bucket.builder().id(UUID.randomUUID()).build(), emptyRepository, new MediaMapper(), input,
                locks.lockArchiveForIterator(ARCHIVE_ID));

        assertThat(iterator.hasNext()).isFalse();
        assertThat(closes).hasValue(1);
        assertThatCode(() -> locks.rejectIfIteratorOwnedByCurrentThread(ARCHIVE_ID)).doesNotThrowAnyException();
    }

    @Test
    void iteratorFailureClosesInputAndReleasesIteratorArchiveLock() {
        MediaRepository emptyRepository = org.mockito.Mockito.mock(MediaRepository.class);
        when(emptyRepository.findByBucketIdOrderById(org.mockito.ArgumentMatchers.any())).thenReturn(List.of());
        AtomicInteger closes = new AtomicInteger();
        InputNaturalOrderIterator input = new InputNaturalOrderIterator() {
            @Override
            public Optional<org.springframework.data.util.Pair<String, byte[]>> next() {
                throw new UncheckedIOException(new IOException("Injected input failure"));
            }

            @Override
            public void close() {
                closes.incrementAndGet();
            }
        };
        ArchiveLockManager locks = new ArchiveLockManager();
        FSBucketNOIterator iterator = new FSBucketNOIterator(
                Bucket.builder().id(UUID.randomUUID()).build(), emptyRepository, new MediaMapper(), input,
                locks.lockArchiveForIterator(ARCHIVE_ID));

        assertThatThrownBy(iterator::hasNext).isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(IOException.class);
        assertThat(closes).hasValue(1);
        assertThatCode(() -> locks.rejectIfIteratorOwnedByCurrentThread(ARCHIVE_ID)).doesNotThrowAnyException();
    }

    private List<Map.Entry<String, byte[]>> readZipEntries(BucketLocationEntity location) throws IOException {
        Path path = storageRegistry.storage(ARCHIVE_ID, location.getId().getStorageName())
                .file(location.getFilePath()).toPath();
        List<Map.Entry<String, byte[]>> entries = new ArrayList<>();
        try (ZipFile zip = new ZipFile(path.toFile())) {
            var enumeration = zip.entries();
            while (enumeration.hasMoreElements()) {
                ZipEntry entry = enumeration.nextElement();
                try (var input = zip.getInputStream(entry)) {
                    entries.add(Map.entry(entry.getName(), input.readAllBytes()));
                }
            }
        }
        return entries;
    }

    private void writeZipEntries(BucketLocationEntity location,
                                 List<Map.Entry<String, byte[]>> entries) throws IOException {
        Path path = storageRegistry.storage(ARCHIVE_ID, location.getId().getStorageName())
                .file(location.getFilePath()).toPath();
        Path temporary = Files.createTempFile(path.getParent(), "iterator-", ".zip");
        try (OutputStream file = Files.newOutputStream(temporary);
             org.apache.commons.compress.archivers.zip.ZipArchiveOutputStream zip =
                     new org.apache.commons.compress.archivers.zip.ZipArchiveOutputStream(file)) {
            for (Map.Entry<String, byte[]> entry : entries) {
                zip.putArchiveEntry(new org.apache.commons.compress.archivers.zip.ZipArchiveEntry(entry.getKey()));
                zip.write(entry.getValue());
                zip.closeArchiveEntry();
            }
        }
        Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING);
    }

    private void corruptZipEntry(BucketLocationEntity location, UUID mediaId) throws IOException {
        Path path = storageRegistry.storage(ARCHIVE_ID, location.getId().getStorageName())
                .file(location.getFilePath()).toPath();
        Map<String, byte[]> entries = new LinkedHashMap<>();
        try (ZipFile zip = new ZipFile(path.toFile())) {
            var enumeration = zip.entries();
            while (enumeration.hasMoreElements()) {
                ZipEntry entry = enumeration.nextElement();
                try (var input = zip.getInputStream(entry)) {
                    entries.put(entry.getName(), input.readAllBytes());
                }
            }
        }
        entries.put(FilePathStrategy.entryName(mediaId), "corrupted".getBytes(UTF_8));
        Path temporary = Files.createTempFile(path.getParent(), "corrupt-", ".zip");
        try (OutputStream file = Files.newOutputStream(temporary);
             ZipOutputStream zip = new ZipOutputStream(file)) {
            for (Map.Entry<String, byte[]> entry : entries.entrySet()) {
                zip.putNextEntry(new ZipEntry(entry.getKey()));
                zip.write(entry.getValue());
                zip.closeEntry();
            }
        }
        Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING);
    }

    @Test
    void rejectsMissingMediaAndMetadataUpdate() {
        UUID mediaId = UUID.randomUUID();

        assertThatThrownBy(() -> service.getContent(mediaId)).isInstanceOf(NoSuchElementException.class);
        assertThatThrownBy(() -> service.updateMetadata(Media.builder().id(mediaId).type(MediaType.PLAIN_TEXT).build()))
                .isInstanceOf(NoSuchElementException.class);
    }

    private List<Future<byte[]>> concurrentSaves(UUID mediaId, IntFunction<byte[]> content, int callers)
            throws InterruptedException {
        ExecutorService executor = Executors.newFixedThreadPool(callers);
        CountDownLatch ready = new CountDownLatch(callers);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<byte[]>> calls = new ArrayList<>(callers);
        boolean started = false;
        try {
            for (int index = 0; index < callers; index++) {
                int callIndex = index;
                calls.add(executor.submit(() -> {
                    ready.countDown();
                    start.await();
                    Media media = Media.builder().id(mediaId).type(MediaType.PLAIN_TEXT).build();
                    byte[] bytes = content.apply(callIndex);
                    service.saveContent(ARCHIVE_ID, media, bytes);
                    return bytes;
                }));
            }
            assertThat(ready.await(10, SECONDS)).isTrue();
            start.countDown();
            started = true;
            executor.shutdown();
            return calls;
        } finally {
            if (!started) {
                start.countDown();
                executor.shutdownNow();
            }
        }
    }

    private ConfigArchive archive(boolean mirroring) {
        ConfigArchive archive = new ConfigArchive();
        archive.setId(ARCHIVE_ID);
        archive.setName("main");
        archive.setMirroringEnabled(mirroring);
        archive.getStorages().add(storage("disk1"));
        archive.getStorages().add(storage("disk2"));
        return archive;
    }

    private Storage storage(String name) {
        return new Storage(name, root.resolve(name).toString(), 10_000_000L);
    }

    private StorageService failingStorage(String name) {
        return new StorageService(storage(name), archiveConfig.getPathDepth()) {
            @Override
            public synchronized String write(UUID id, byte[] bytes) {
                throw new UncheckedIOException(new IOException("Injected write failure on " + name));
            }
        };
    }

    private StorageService failingArchiveStorage(String name) {
        return new StorageService(storage(name), archiveConfig.getPathDepth()) {
            @Override
            public OutputStream openArchiveOutputStream(UUID id) {
                throw new UncheckedIOException(new IOException("Injected ZIP open failure on " + name));
            }
        };
    }

    private RecordingStorageService otherDisk(RecordingStorageService disk) {
        return disk == disk1 ? disk2 : disk1;
    }

    private enum ArchiveFailure {
        APPEND,
        FLUSH,
        CLOSE
    }

    private static final class RecordingStorageService extends StorageService {

        private final AtomicInteger reads = new AtomicInteger();
        private volatile ArchiveFailure archiveFailure;

        private RecordingStorageService(Storage storage) {
            super(storage, 2);
        }

        @Override
        public byte[] read(String relativePath) {
            reads.incrementAndGet();
            return super.read(relativePath);
        }

        @Override
        public OutputStream openArchiveOutputStream(UUID id) {
            OutputStream output = super.openArchiveOutputStream(id);
            return new FilterOutputStream(output) {
                @Override
                public void write(int value) throws IOException {
                    failAppend();
                    out.write(value);
                }

                @Override
                public void write(byte[] bytes, int offset, int length) throws IOException {
                    failAppend();
                    out.write(bytes, offset, length);
                }

                @Override
                public void flush() throws IOException {
                    if (archiveFailure == ArchiveFailure.FLUSH) {
                        throw new IOException("Injected ZIP flush failure");
                    }
                    out.flush();
                }

                @Override
                public void close() throws IOException {
                    out.close();
                    if (archiveFailure == ArchiveFailure.CLOSE) {
                        throw new IOException("Injected ZIP close failure");
                    }
                }

                private void failAppend() throws IOException {
                    if (archiveFailure == ArchiveFailure.APPEND) {
                        throw new IOException("Injected ZIP append failure");
                    }
                }
            };
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @EntityScan(basePackageClasses = MediaEntity.class)
    @EnableJpaRepositories(basePackageClasses = MediaRepository.class)
    static class JpaTestConfiguration {
    }
}
