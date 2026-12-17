package context.archive.service;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.compress.ArchiveFactory;
import context.archive.compress.in.InputNaturalOrderIterator;
import context.archive.compress.random.FSFileArchive;
import context.archive.model.Bucket;
import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.Media;
import context.archive.model.MediaEntity;
import context.archive.model.MediaLocationEntity;
import context.archive.model.MediaType;
import context.archive.model.StorageMode;
import context.archive.repository.BucketRepository;
import context.archive.repository.MediaLocationRepository;
import context.archive.repository.MediaRepository;
import context.archive.service.bucket.ActiveBucketManager;
import context.archive.service.io.Checksums;
import context.archive.service.io.FilePathStrategy;
import lombok.RequiredArgsConstructor;
import org.springframework.data.util.Pair;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.zip.ZipFile;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW;

@Service
@RequiredArgsConstructor
public class FSMediaServiceImpl implements MediaService {

    private final ArchiveConfig archiveConfig;
    private final MediaRepository mediaRepository;
    private final MediaLocationRepository mediaLocationRepository;
    private final BucketRepository bucketRepository;
    private final MediaMapper mediaMapper;
    private final ArchiveLockManager archiveLockManager;
    private final ReplicaManager replicaManager;
    private final ActiveBucketManager activeBucketManager;
    private final PlatformTransactionManager transactionManager;

    @Override
    public Optional<Media> findById(UUID mediaId) {
        if (mediaId == null) {
            throw new IllegalArgumentException("Media id cannot be null");
        }
        return mediaRepository.findById(mediaId).map(mediaMapper::toMedia);
    }

    @Override
    public void saveContent(UUID archiveId, Media media, byte[] bytes) {
        if (archiveId == null || media == null || bytes == null || media.getType() == null) {
            throw new IllegalArgumentException("Archive id, media, media type and bytes cannot be null");
        }
        ConfigArchive archive = archive(archiveId);
        String text = isText(media.getType()) ? decodeUtf8(media, bytes) : null;
        withLockedTransaction(archiveId, () -> {
            saveContent(archive, media, bytes, text);
            return null;
        });
    }

    private void saveContent(ConfigArchive archive, Media media, byte[] bytes, String text) {
        if (media.getId() == null) {
            media.setId(UUID.randomUUID());
        }
        media.setLength((long) bytes.length);
        media.setChecksum(Checksums.sha256(bytes));
        if (media.getCreatedAt() == null) {
            media.setCreatedAt(LocalDateTime.now());
        }

        Optional<MediaEntity> existing = mediaRepository.findById(media.getId());
        if (existing.isPresent()) {
            if (existing.get().getChecksum().equals(media.getChecksum())) {
                return;
            }
            throw new IllegalArgumentException("Media content is immutable: " + media.getId());
        }

        MediaEntity entity = mediaMapper.toEntity(archive.getId(), media);
        if (text != null && bytes.length <= archiveConfig.getSizeLimitForInlineText()) {
            media.setBodyText(text);
            entity.setBodyText(text);
            entity.setStorageMode(StorageMode.INLINE);
            mediaRepository.save(entity);
            return;
        }
        if (bytes.length > archiveConfig.getSizeLimitForSeparatedFile()) {
            media.setBodyText(null);
            entity.setBodyText(null);
            entity.setStorageMode(StorageMode.FILE);
            List<MediaLocationEntity> locations = replicaManager.writeFile(archive.getId(), entity, bytes);
            mediaRepository.save(entity);
            mediaLocationRepository.saveAll(locations);
            return;
        }
        media.setBodyText(null);
        entity.setBodyText(null);
        entity.setStorageMode(StorageMode.ZIP);
        BucketEntity bucket = activeBucketManager.append(archive.getId(), entity, bytes);
        entity.setBucketId(bucket.getId());
        mediaRepository.save(entity);
    }

    @Override
    public void updateMetadata(Media media) {
        if (media == null || media.getId() == null || media.getType() == null) {
            throw new IllegalArgumentException("Media, media id and media type cannot be null");
        }
        UUID archiveId = mediaRepository.findById(media.getId())
                .orElseThrow(() -> new NoSuchElementException("Media not found: " + media.getId()))
                .getArchiveId();
        withLockedTransaction(archiveId, () -> {
            MediaEntity entity = mediaRepository.findById(media.getId())
                    .orElseThrow(() -> new NoSuchElementException("Media not found: " + media.getId()));
            mediaMapper.updateMetadata(entity, media);
            mediaRepository.save(entity);
            return null;
        });
    }

    private <T> T withLockedTransaction(UUID archiveId, Supplier<T> action) {
        return archiveLockManager.withArchiveLock(archiveId, () -> {
            TransactionTemplate transaction = new TransactionTemplate(transactionManager);
            transaction.setPropagationBehavior(PROPAGATION_REQUIRES_NEW);
            activeBucketManager.clearCompletionFailure();
            try {
                return transaction.execute(status -> action.get());
            } catch (RuntimeException | Error original) {
                IllegalStateException failure = activeBucketManager.pollCompletionFailure();
                if (failure != null) {
                    failure.addSuppressed(original);
                    throw failure;
                }
                throw original;
            } finally {
                activeBucketManager.clearCompletionFailure();
            }
        });
    }

    @Override
    public byte[] getContent(UUID mediaId) {
        if (mediaId == null) {
            throw new IllegalArgumentException("Media id cannot be null");
        }
        MediaEntity entity = mediaRepository.findById(mediaId)
                .orElseThrow(() -> new NoSuchElementException("Media not found: " + mediaId));
        return archiveLockManager.withArchiveLock(entity.getArchiveId(), () -> readContent(
                mediaRepository.findById(mediaId)
                        .orElseThrow(() -> new NoSuchElementException("Media not found: " + mediaId))));
    }

    private byte[] readContent(MediaEntity entity) {
        if (entity.getStorageMode() == StorageMode.INLINE) {
            if (entity.getBodyText() == null) {
                throw new IllegalStateException("Inline media has no body: " + entity.getId());
            }
            byte[] bytes = entity.getBodyText().getBytes(UTF_8);
            verifyChecksum(entity, bytes);
            return bytes;
        }
        if (entity.getStorageMode() == StorageMode.ZIP) {
            return readZipContent(entity);
        }
        if (entity.getStorageMode() != StorageMode.FILE) {
            throw new IllegalStateException("Unsupported storage mode for media " + entity.getId());
        }

        List<IOException> failures = new ArrayList<>();
        for (MediaLocationEntity location : replicaManager.readLocations(entity.getId())) {
            try {
                byte[] bytes = replicaManager.readLocation(location);
                if (archiveConfig.isVerifyChecksum() && !Checksums.matches(bytes, entity.getChecksum())) {
                    throw new IOException("Checksum mismatch for media " + entity.getId()
                            + " on storage " + location.getId().getStorageName());
                }
                return bytes;
            } catch (UncheckedIOException e) {
                failures.add(e.getCause());
                replicaManager.markCorrupt(location);
            } catch (IOException | IllegalArgumentException e) {
                failures.add(e instanceof IOException ioException ? ioException : new IOException(e));
                replicaManager.markCorrupt(location);
            }
        }
        IOException cause = failures.isEmpty()
                ? new IOException("No available file replicas")
                : failures.get(0);
        UncheckedIOException failure = new UncheckedIOException("Cannot read media " + entity.getId(), cause);
        failures.stream().skip(1).forEach(failure::addSuppressed);
        throw failure;
    }

    private byte[] readZipContent(MediaEntity entity) {
        activeBucketManager.closeBucket(entity.getBucketId());
        List<IOException> failures = new ArrayList<>();
        for (BucketLocationEntity location : replicaManager.readBucketLocations(entity.getBucketId())) {
            try (FSFileArchive archive = new ArchiveFactory().initFSFileArchive(
                    ArchiveFactory.ArchiveImplementation.ZIP, replicaManager.bucketFile(location))) {
                byte[] bytes = archive.get(FilePathStrategy.entryName(entity.getId()));
                if (bytes == null) {
                    throw new IOException("ZIP entry not found for media " + entity.getId());
                }
                if (archiveConfig.isVerifyChecksum() && !Checksums.matches(bytes, entity.getChecksum())) {
                    throw new IOException("Checksum mismatch for media " + entity.getId()
                            + " on storage " + location.getId().getStorageName());
                }
                return bytes;
            } catch (UncheckedIOException e) {
                failures.add(e.getCause());
                replicaManager.markCorrupt(location);
            } catch (IOException | IllegalArgumentException e) {
                failures.add(e instanceof IOException ioException ? ioException : new IOException(e));
                replicaManager.markCorrupt(location);
            }
        }
        IOException cause = failures.isEmpty()
                ? new IOException("No available ZIP replicas")
                : failures.get(0);
        UncheckedIOException failure = new UncheckedIOException("Cannot read media " + entity.getId(), cause);
        failures.stream().skip(1).forEach(failure::addSuppressed);
        throw failure;
    }

    private void verifyChecksum(MediaEntity entity, byte[] bytes) {
        if (archiveConfig.isVerifyChecksum() && !Checksums.matches(bytes, entity.getChecksum())) {
            throw new IllegalStateException("Inline media checksum mismatch: " + entity.getId());
        }
    }

    private ConfigArchive archive(UUID archiveId) {
        return archiveConfig.getArchives().stream()
                .filter(archive -> archive.getId().equals(archiveId))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Archive is not configured: " + archiveId));
    }

    private static boolean isText(MediaType type) {
        return type == MediaType.PLAIN_TEXT || type == MediaType.FORMATTED_TEXT || type == MediaType.CODE;
    }

    private static String decodeUtf8(Media media, byte[] bytes) {
        try {
            return UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("Media text is not valid UTF-8: " + media.getId(), e);
        }
    }

    @Override
    public Optional<Bucket> getMediaChannel(Media media) {
        if (media == null || media.getId() == null) {
            throw new IllegalArgumentException("Media and media id cannot be null");
        }
        return mediaRepository.findById(media.getId())
                .filter(entity -> entity.getBucketId() != null)
                .flatMap(entity -> bucketMetadata(entity.getBucketId()));
    }

    @Override
    public Optional<Bucket> getBucketMetadata(UUID bucketId) {
        if (bucketId == null) {
            throw new IllegalArgumentException("Bucket id cannot be null");
        }
        return bucketMetadata(bucketId);
    }

    private Optional<Bucket> bucketMetadata(UUID bucketId) {
        return bucketRepository.findById(bucketId).map(FSArchiveServiceImpl::toBucket);
    }

    @Override
    public Iterator<Pair<Media, byte[]>> mediaIteratorInNaturalOrder(Bucket bucket) {
        if (bucket == null || bucket.getId() == null) {
            throw new IllegalArgumentException("Bucket and bucket id cannot be null");
        }
        BucketEntity entity = bucketEntity(bucket.getId());
        ArchiveLockManager.ArchiveLockHandle lock = archiveLockManager.lockArchiveForIterator(entity.getArchiveId());
        try {
            activeBucketManager.closeBucket(bucket.getId());
            Set<String> expectedEntries = new HashSet<>();
            for (MediaEntity media : mediaRepository.findByBucketIdOrderById(bucket.getId())) {
                expectedEntries.add(FilePathStrategy.entryName(media.getId()));
            }
            return new FSBucketNOIterator(bucket, mediaRepository, mediaMapper,
                    replicaManager.readBucketLocations(bucket.getId()),
                    location -> openBucketIterator(location, expectedEntries),
                    replicaManager::markCorrupt, archiveConfig.isVerifyChecksum(), lock);
        } catch (RuntimeException | Error e) {
            lock.close();
            throw e;
        }
    }

    private InputNaturalOrderIterator openBucketIterator(BucketLocationEntity location, Set<String> expectedEntries) {
        UUID bucketId = location.getId().getObjectId();
        try (ZipFile zip = new ZipFile(replicaManager.bucketFile(location))) {
            Set<String> names = new HashSet<>();
            var entries = zip.entries();
            while (entries.hasMoreElements()) {
                String name = entries.nextElement().getName();
                if (!names.add(name)) {
                    throw new IOException("Duplicate ZIP entry " + name + " in bucket " + bucketId);
                }
            }
            Set<String> missing = new HashSet<>(expectedEntries);
            missing.removeAll(names);
            if (!missing.isEmpty()) {
                throw new IOException("ZIP is missing media entries " + missing + " in bucket " + bucketId);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot validate ZIP entries for bucket " + bucketId, e);
        }
        return new ArchiveFactory().initInputNaturalOrderIterator(
                ArchiveFactory.ArchiveImplementation.ZIP, replicaManager.bucketFile(location));
    }

    private BucketEntity bucketEntity(UUID bucketId) {
        return bucketRepository.findById(bucketId)
                .orElseThrow(() -> new NoSuchElementException("Bucket not found: " + bucketId));
    }
}
