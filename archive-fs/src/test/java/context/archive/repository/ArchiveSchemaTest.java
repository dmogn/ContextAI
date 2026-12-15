package context.archive.repository;

import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.BucketState;
import context.archive.model.LocationId;
import context.archive.model.LocationState;
import context.archive.model.MaintenanceLogEntity;
import context.archive.model.MaintenanceOperation;
import context.archive.model.MaintenanceStatus;
import context.archive.model.MediaEntity;
import context.archive.model.MediaLocationEntity;
import context.archive.model.MediaType;
import context.archive.model.StorageMode;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.persistence.autoconfigure.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.time.LocalDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.flyway.enabled=true",
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.datasource.url=jdbc:h2:mem:archive;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
})
@ContextConfiguration(classes = ArchiveSchemaTest.JpaTestConfiguration.class)
class ArchiveSchemaTest {

    private static final UUID ARCHIVE_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private static final LocalDateTime CREATED_AT = LocalDateTime.of(2026, 1, 2, 3, 4, 5);

    @Autowired
    private MediaRepository mediaRepository;
    @Autowired
    private BucketRepository bucketRepository;
    @Autowired
    private MediaLocationRepository mediaLocationRepository;
    @Autowired
    private BucketLocationRepository bucketLocationRepository;
    @Autowired
    private MaintenanceLogRepository maintenanceLogRepository;
    @Autowired
    private EntityManager entityManager;

    @Test
    void persistsMediaAndBucketUsingFlywaySchema() {
        BucketEntity bucket = bucket(CREATED_AT);
        bucketRepository.saveAndFlush(bucket);

        MediaEntity media = media(bucket.getId(), UUID.fromString("00000000-0000-0000-0000-000000000002"));
        media.setSearchText("searchable text");
        media.setEmbedding(new byte[]{1, 2, 3, 4});
        mediaRepository.saveAndFlush(media);

        MediaEntity fileMedia = media(null, UUID.fromString("00000000-0000-0000-0000-000000000003"));
        fileMedia.setStorageMode(StorageMode.FILE);
        fileMedia.setBodyText(null);
        mediaRepository.saveAndFlush(fileMedia);

        MediaLocationEntity mediaLocation = new MediaLocationEntity();
        mediaLocation.setId(new LocationId(fileMedia.getId(), "disk1"));
        mediaLocation.setArchiveId(ARCHIVE_ID);
        mediaLocation.setFilePath("00/00/media.bin");
        mediaLocation.setState(LocationState.AVAILABLE);
        mediaLocation.setLastCheckedAt(CREATED_AT.plusMinutes(1));
        mediaLocationRepository.saveAndFlush(mediaLocation);

        BucketLocationEntity bucketLocation = new BucketLocationEntity();
        bucketLocation.setId(new LocationId(bucket.getId(), "disk2"));
        bucketLocation.setArchiveId(ARCHIVE_ID);
        bucketLocation.setFilePath("00/00/bucket.zip");
        bucketLocation.setState(LocationState.MISSING);
        bucketLocation.setLastCheckedAt(CREATED_AT.plusMinutes(2));
        bucketLocationRepository.saveAndFlush(bucketLocation);

        MaintenanceLogEntity maintenanceLog = new MaintenanceLogEntity();
        maintenanceLog.setId(UUID.randomUUID());
        maintenanceLog.setArchiveId(ARCHIVE_ID);
        maintenanceLog.setOperation(MaintenanceOperation.INVENTORY);
        maintenanceLog.setStatus(MaintenanceStatus.SUCCEEDED);
        maintenanceLog.setStartedAt(CREATED_AT.plusMinutes(3));
        maintenanceLog.setFinishedAt(CREATED_AT.plusMinutes(4));
        maintenanceLog.setReport("Checked 1 media and 1 bucket");
        maintenanceLogRepository.saveAndFlush(maintenanceLog);

        entityManager.clear();

        BucketEntity persistedBucket = bucketRepository.findById(bucket.getId()).orElseThrow();
        assertThat(persistedBucket.getArchiveId()).isEqualTo(ARCHIVE_ID);
        assertThat(persistedBucket.getState()).isEqualTo(BucketState.SEALED);
        assertThat(persistedBucket.getMediaCount()).isEqualTo(1L);
        assertThat(persistedBucket.getSize()).isEqualTo(12L);
        assertThat(persistedBucket.getCreatedAt()).isEqualTo(CREATED_AT);
        assertThat(persistedBucket.getLastWriteAt()).isEqualTo(CREATED_AT.plusSeconds(1));
        assertThat(persistedBucket.getSealedAt()).isEqualTo(CREATED_AT.plusSeconds(2));
        assertThat(bucketRepository.findFirstByArchiveIdAndState(ARCHIVE_ID, BucketState.SEALED))
                .isPresent()
                .get()
                .extracting(BucketEntity::getId)
                .isEqualTo(bucket.getId());

        MediaEntity persistedMedia = mediaRepository.findById(media.getId()).orElseThrow();
        assertThat(persistedMedia.getArchiveId()).isEqualTo(ARCHIVE_ID);
        assertThat(persistedMedia.getType()).isEqualTo(MediaType.PLAIN_TEXT);
        assertThat(persistedMedia.getLength()).isEqualTo(12L);
        assertThat(persistedMedia.getChecksum()).isEqualTo("0123456789abcdef".repeat(4));
        assertThat(persistedMedia.getOriginalSourceType()).isEqualTo("telegram");
        assertThat(persistedMedia.getOriginalSourcePath()).isEqualTo("channel/message");
        assertThat(persistedMedia.getOriginalId()).isEqualTo("42");
        assertThat(persistedMedia.getBodyText()).isEqualTo("inline text");
        assertThat(persistedMedia.getStorageMode()).isEqualTo(StorageMode.ZIP);
        assertThat(persistedMedia.getBucketId()).isEqualTo(bucket.getId());
        assertThat(persistedMedia.getCreatedAt()).isEqualTo(CREATED_AT);
        assertThat(persistedMedia.getSearchText()).isEqualTo("searchable text");
        assertThat(persistedMedia.getEmbedding()).containsExactly(1, 2, 3, 4);
        assertThat(mediaRepository.findByBucketIdOrderById(bucket.getId()))
                .extracting(MediaEntity::getId)
                .containsExactly(media.getId());

        MediaLocationEntity persistedMediaLocation = mediaLocationRepository
                .findById(new LocationId(fileMedia.getId(), "disk1"))
                .orElseThrow();
        assertThat(persistedMediaLocation.getArchiveId()).isEqualTo(ARCHIVE_ID);
        assertThat(persistedMediaLocation.getFilePath()).isEqualTo("00/00/media.bin");
        assertThat(persistedMediaLocation.getState()).isEqualTo(LocationState.AVAILABLE);
        assertThat(persistedMediaLocation.getLastCheckedAt()).isEqualTo(CREATED_AT.plusMinutes(1));

        BucketLocationEntity persistedBucketLocation = bucketLocationRepository
                .findById(new LocationId(bucket.getId(), "disk2"))
                .orElseThrow();
        assertThat(persistedBucketLocation.getArchiveId()).isEqualTo(ARCHIVE_ID);
        assertThat(persistedBucketLocation.getFilePath()).isEqualTo("00/00/bucket.zip");
        assertThat(persistedBucketLocation.getState()).isEqualTo(LocationState.MISSING);
        assertThat(persistedBucketLocation.getLastCheckedAt()).isEqualTo(CREATED_AT.plusMinutes(2));

        MaintenanceLogEntity persistedLog = maintenanceLogRepository.findById(maintenanceLog.getId()).orElseThrow();
        assertThat(persistedLog.getArchiveId()).isEqualTo(ARCHIVE_ID);
        assertThat(persistedLog.getOperation()).isEqualTo(MaintenanceOperation.INVENTORY);
        assertThat(persistedLog.getStatus()).isEqualTo(MaintenanceStatus.SUCCEEDED);
        assertThat(persistedLog.getStartedAt()).isEqualTo(CREATED_AT.plusMinutes(3));
        assertThat(persistedLog.getFinishedAt()).isEqualTo(CREATED_AT.plusMinutes(4));
        assertThat(persistedLog.getReport()).isEqualTo("Checked 1 media and 1 bucket");
    }

    private BucketEntity bucket(LocalDateTime createdAt) {
        BucketEntity bucket = new BucketEntity();
        bucket.setId(UUID.randomUUID());
        bucket.setArchiveId(ARCHIVE_ID);
        bucket.setState(BucketState.SEALED);
        bucket.setMediaCount(1L);
        bucket.setSize(12L);
        bucket.setCreatedAt(createdAt);
        bucket.setLastWriteAt(createdAt.plusSeconds(1));
        bucket.setSealedAt(createdAt.plusSeconds(2));
        return bucket;
    }

    private MediaEntity media(UUID bucketId, UUID mediaId) {
        MediaEntity media = new MediaEntity();
        media.setId(mediaId);
        media.setArchiveId(ARCHIVE_ID);
        media.setType(MediaType.PLAIN_TEXT);
        media.setLength(12L);
        media.setChecksum("0123456789abcdef".repeat(4));
        media.setOriginalSourceType("telegram");
        media.setOriginalSourcePath("channel/message");
        media.setOriginalId("42");
        media.setBodyText("inline text");
        media.setStorageMode(StorageMode.ZIP);
        media.setBucketId(bucketId);
        media.setCreatedAt(CREATED_AT);
        return media;
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @EntityScan(basePackageClasses = MediaEntity.class)
    @EnableJpaRepositories(basePackageClasses = MediaRepository.class)
    static class JpaTestConfiguration {
    }
}
