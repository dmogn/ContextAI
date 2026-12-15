package context.archive.service;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.Archive;
import context.archive.model.Bucket;
import context.archive.model.BucketEntity;
import context.archive.model.BucketState;
import context.archive.model.MediaEntity;
import context.archive.model.Storage;
import context.archive.repository.BucketRepository;
import context.archive.repository.MediaRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@TestPropertySource(properties = {
        "spring.flyway.enabled=true",
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.datasource.url=jdbc:h2:mem:archive_service;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
})
@ContextConfiguration(classes = FSArchiveServiceImplTest.JpaTestConfiguration.class)
@Import({ArchiveConfig.class, FSArchiveServiceImpl.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class FSArchiveServiceImplTest {

    private static final UUID ARCHIVE_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");

    @Autowired
    private ArchiveConfig archiveConfig;

    @Autowired
    private BucketRepository bucketRepository;

    @Autowired
    private FSArchiveServiceImpl service;

    @BeforeEach
    void setUp() {
        bucketRepository.deleteAll();
        archiveConfig.getArchives().clear();
        ConfigArchive archive = new ConfigArchive();
        archive.setId(ARCHIVE_ID);
        archive.setName("main");
        archive.getStorages().add(new Storage("disk1", "c:/archive/disk1", 1000L));
        archiveConfig.getArchives().add(archive);
    }

    @Test
    void returnsDetachedConfigurationCopies() {
        List<Archive> archives = service.getArchives();
        List<Storage> storages = service.getArchiveStorages(ARCHIVE_ID);

        assertThat(archives).singleElement().satisfies(archive -> {
            assertThat(archive.getId()).isEqualTo(ARCHIVE_ID);
            assertThat(archive.getName()).isEqualTo("main");
        });
        assertThat(storages).singleElement().satisfies(storage -> {
            assertThat(storage.getName()).isEqualTo("disk1");
            assertThat(storage.getPath()).isEqualTo("c:/archive/disk1");
            assertThat(storage.getMaxSize()).isEqualTo(1000L);
        });

        archives.get(0).setName("changed");
        storages.get(0).setName("changed");
        assertThat(service.getArchives().get(0).getName()).isEqualTo("main");
        assertThat(service.getArchiveStorages(ARCHIVE_ID).get(0).getName()).isEqualTo("disk1");
        assertThatThrownBy(() -> archives.add(Archive.builder().build()))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> storages.add(new Storage()))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void iteratesOnlyBucketMetadataInIdOrder() {
        BucketEntity second = bucket(UUID.fromString("ffffffff-2222-3333-4444-555555555555"), 2, 20);
        BucketEntity first = bucket(UUID.fromString("00000000-2222-3333-4444-555555555555"), 1, 10);
        bucketRepository.saveAll(List.of(second, first));

        Iterator<Bucket> iterator = service.bucketIterator(ARCHIVE_ID);

        assertThat(iterator).toIterable().extracting(Bucket::getId)
                .containsExactly(first.getId(), second.getId());
        assertThat(service.bucketIterator(ARCHIVE_ID)).toIterable()
                .extracting(Bucket::getMediaCount, Bucket::getSize)
                .containsExactly(org.assertj.core.groups.Tuple.tuple(1L, 10L),
                        org.assertj.core.groups.Tuple.tuple(2L, 20L));
    }

    @Test
    void rejectsUnknownArchiveStorageAndBucketRequests() {
        UUID unknown = UUID.randomUUID();

        assertThatIllegalArgumentException().isThrownBy(() -> service.getArchiveStorages(unknown));
        assertThatIllegalArgumentException().isThrownBy(() -> service.bucketIterator(unknown));
        assertThat(service.bucketIterator(ARCHIVE_ID)).isExhausted();
    }

    private static BucketEntity bucket(UUID id, long count, long size) {
        BucketEntity bucket = new BucketEntity();
        bucket.setId(id);
        bucket.setArchiveId(ARCHIVE_ID);
        bucket.setState(BucketState.SEALED);
        bucket.setMediaCount(count);
        bucket.setSize(size);
        bucket.setCreatedAt(LocalDateTime.now());
        bucket.setLastWriteAt(LocalDateTime.now());
        bucket.setSealedAt(LocalDateTime.now());
        return bucket;
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    @EntityScan(basePackageClasses = MediaEntity.class)
    @EnableJpaRepositories(basePackageClasses = MediaRepository.class)
    static class JpaTestConfiguration {
    }
}
