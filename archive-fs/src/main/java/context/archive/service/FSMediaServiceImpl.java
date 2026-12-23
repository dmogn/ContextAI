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
import lombok.extern.slf4j.Slf4j;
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

@Slf4j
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
            log.warn("findById called with null Media id");
            throw new IllegalArgumentException("Media id cannot be null");
        }
        Optional<Media> result = mediaRepository.findById(mediaId).map(mediaMapper::toMedia);
        log.trace("findById for {} returned present={}", mediaId, result.isPresent());
        return result;
    }

    @Override
    public void saveContent(UUID archiveId, Media media, byte[] bytes) {
        if (archiveId == null || media == null || bytes == null || media.getType() == null) {
            log.warn("Rejecting saveContent with null archiveId, media, media type or bytes");
            throw new IllegalArgumentException("Archive id, media, media type and bytes cannot be null");
        }
        ConfigArchive archive = archive(archiveId);
        String text = isText(media.getType()) ? decodeUtf8(media, bytes) : null;
        log.debug("Saving Media for archive {}: id={}, type={}, bytes={}",
                archiveId, media.getId(), media.getType(), bytes.length);
        try {
            withLockedTransaction(archiveId, () -> {
                saveContent(archive, media, bytes, text);
                return null;
            });
            log.debug("Media {} saved for archive {} (length={}, checksum={})",
                    media.getId(), archiveId, media.getLength(), media.getChecksum());
        } catch (IllegalArgumentException e) {
            log.warn("Saving Media rejected for archive {} and id {}: {}", archiveId, media.getId(), e.getMessage());
            throw e;
        } catch (RuntimeException e) {
            log.error("Saving Media failed for archive {} and id {}", archiveId, media.getId(), e);
            throw e;
        }
    }

    private void saveContent(ConfigArchive archive, Media media, byte[] bytes, String text) {
        if (media.getId() == null) {
            media.setId(UUID.randomUUID());
            log.trace("Generated new Media id {} for archive {}", media.getId(), archive.getId());
        }
        media.setLength((long) bytes.length);
        media.setChecksum(Checksums.sha256(bytes));
        if (media.getCreatedAt() == null) {
            media.setCreatedAt(LocalDateTime.now());
        }

        Optional<MediaEntity> existing = mediaRepository.findById(media.getId());
        if (existing.isPresent()) {
            if (existing.get().getChecksum().equals(media.getChecksum())) {
                log.debug("Idempotent save for existing Media {}: matching checksum", media.getId());
                return;
            }
            log.warn("Rejecting immutable Media overwrite for {} with different checksum", media.getId());
            throw new IllegalArgumentException("Media content is immutable: " + media.getId());
        }

        MediaEntity entity = mediaMapper.toEntity(archive.getId(), media);
        if (text != null && bytes.length <= archiveConfig.getSizeLimitForInlineText()) {
            media.setBodyText(text);
            entity.setBodyText(text);
            entity.setStorageMode(StorageMode.INLINE);
            mediaRepository.save(entity);
            log.debug("Media {} stored INLINE in database", media.getId());
            return;
        }
        if (bytes.length > archiveConfig.getSizeLimitForSeparatedFile()) {
            media.setBodyText(null);
            entity.setBodyText(null);
            entity.setStorageMode(StorageMode.FILE);
            List<MediaLocationEntity> locations = replicaManager.writeFile(archive.getId(), entity, bytes);
            mediaRepository.save(entity);
            mediaLocationRepository.saveAll(locations);
            log.debug("Media {} stored as separate FILE with {} location record(s)", media.getId(), locations.size());
            return;
        }
        media.setBodyText(null);
        entity.setBodyText(null);
        entity.setStorageMode(StorageMode.ZIP);
        log.debug("Media {} selected for ZIP storage in archive {}", media.getId(), archive.getId());
        BucketEntity bucket = activeBucketManager.append(archive.getId(), entity, bytes);
        entity.setBucketId(bucket.getId());
        mediaRepository.save(entity);
        log.debug("Media {} assigned to ZIP bucket {}", media.getId(), bucket.getId());
    }

    @Override
    public void updateMetadata(Media media) {
        if (media == null || media.getId() == null || media.getType() == null) {
            log.warn("Rejecting updateMetadata with null media, id or type");
            throw new IllegalArgumentException("Media, media id and media type cannot be null");
        }
        Optional<MediaEntity> lookup = mediaRepository.findById(media.getId());
        if (lookup.isEmpty()) {
            log.warn("Cannot update metadata for missing Media {}", media.getId());
            throw new NoSuchElementException("Media not found: " + media.getId());
        }
        UUID archiveId = lookup.get().getArchiveId();
        withLockedTransaction(archiveId, () -> {
            MediaEntity entity = mediaRepository.findById(media.getId())
                    .orElseThrow(() -> new NoSuchElementException("Media not found: " + media.getId()));
            mediaMapper.updateMetadata(entity, media);
            mediaRepository.save(entity);
            return null;
        });
        log.debug("Metadata updated for Media {} in archive {}", media.getId(), archiveId);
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
                    log.error("Transaction completion reconciliation failed for archive {}", archiveId, failure);
                    failure.addSuppressed(original);
                    throw failure;
                }
                log.debug("Transaction rolled back for archive {}: {}", archiveId, original.getMessage());
                throw original;
            } finally {
                activeBucketManager.clearCompletionFailure();
            }
        });
    }

    @Override
    public byte[] getContent(UUID mediaId) {
        if (mediaId == null) {
            log.warn("getContent called with null Media id");
            throw new IllegalArgumentException("Media id cannot be null");
        }
        MediaEntity entity = mediaRepository.findById(mediaId)
                .orElseThrow(() -> {
                    log.warn("getContent requested for missing Media {}", mediaId);
                    return new NoSuchElementException("Media not found: " + mediaId);
                });
        return archiveLockManager.withArchiveLock(entity.getArchiveId(), () -> readContent(
                mediaRepository.findById(mediaId)
                        .orElseThrow(() -> new NoSuchElementException("Media not found: " + mediaId))));
    }

    private byte[] readContent(MediaEntity entity) {
        if (entity.getStorageMode() == StorageMode.INLINE) {
            if (entity.getBodyText() == null) {
                log.error("Inline Media {} has null body_text", entity.getId());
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
            log.error("Media {} has unsupported storage mode {}", entity.getId(), entity.getStorageMode());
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
                log.warn("Reading file replica failed for Media {} on storage {}; trying next replica",
                        entity.getId(), location.getId().getStorageName(), e);
                replicaManager.markCorrupt(location);
            } catch (IOException | IllegalArgumentException e) {
                failures.add(e instanceof IOException ioException ? ioException : new IOException(e));
                log.warn("Reading or validating file replica failed for Media {} on storage {}; trying next replica",
                        entity.getId(), location.getId().getStorageName(), e);
                replicaManager.markCorrupt(location);
            }
        }
        IOException cause = failures.isEmpty()
                ? new IOException("No available file replicas")
                : failures.get(0);
        UncheckedIOException failure = new UncheckedIOException("Cannot read media " + entity.getId(), cause);
        failures.stream().skip(1).forEach(failure::addSuppressed);
        log.error("Cannot read Media {} from any file replica", entity.getId(), failure);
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
                log.warn("Reading ZIP replica failed for Media {} on storage {}; trying next replica",
                        entity.getId(), location.getId().getStorageName(), e);
                replicaManager.markCorrupt(location);
            } catch (IOException | IllegalArgumentException e) {
                failures.add(e instanceof IOException ioException ? ioException : new IOException(e));
                log.warn("Reading or validating ZIP replica failed for Media {} on storage {}; trying next replica",
                        entity.getId(), location.getId().getStorageName(), e);
                replicaManager.markCorrupt(location);
            }
        }
        IOException cause = failures.isEmpty()
                ? new IOException("No available ZIP replicas")
                : failures.get(0);
        UncheckedIOException failure = new UncheckedIOException("Cannot read media " + entity.getId(), cause);
        failures.stream().skip(1).forEach(failure::addSuppressed);
        log.error("Cannot read Media {} from any ZIP replica", entity.getId(), failure);
        throw failure;
    }

    private void verifyChecksum(MediaEntity entity, byte[] bytes) {
        if (archiveConfig.isVerifyChecksum() && !Checksums.matches(bytes, entity.getChecksum())) {
            log.error("Inline checksum mismatch for Media {}", entity.getId());
            throw new IllegalStateException("Inline media checksum mismatch: " + entity.getId());
        }
    }

    private ConfigArchive archive(UUID archiveId) {
        return archiveConfig.getArchives().stream()
                .filter(archive -> archive.getId().equals(archiveId))
                .findFirst()
                .orElseThrow(() -> {
                    log.warn("Archive {} is not configured for Media operation", archiveId);
                    return new IllegalArgumentException("Archive is not configured: " + archiveId);
                });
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
            log.warn("Rejecting non-UTF-8 content for text Media {}", media.getId(), e);
            throw new IllegalArgumentException("Media text is not valid UTF-8: " + media.getId(), e);
        }
    }

    @Override
    public Optional<Bucket> getMediaChannel(Media media) {
        if (media == null || media.getId() == null) {
            log.warn("getMediaChannel called with null media or id");
            throw new IllegalArgumentException("Media and media id cannot be null");
        }
        Optional<Bucket> result = mediaRepository.findById(media.getId())
                .filter(entity -> entity.getBucketId() != null)
                .flatMap(entity -> bucketMetadata(entity.getBucketId()));
        log.trace("getMediaChannel for Media {} returned present={}", media.getId(), result.isPresent());
        return result;
    }

    @Override
    public Optional<Bucket> getBucketMetadata(UUID bucketId) {
        if (bucketId == null) {
            log.warn("getBucketMetadata called with null bucket id");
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
            log.warn("mediaIteratorInNaturalOrder called with null bucket or id");
            throw new IllegalArgumentException("Bucket and bucket id cannot be null");
        }
        BucketEntity entity = bucketEntity(bucket.getId());
        log.info("Creating natural-order iterator for bucket {}", bucket.getId());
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
            log.error("Cannot create natural-order iterator for bucket {}", bucket.getId(), e);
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
            log.warn("ZIP prevalidation failed for bucket {} on storage {}",
                    bucketId, location.getId().getStorageName(), e);
            throw new UncheckedIOException("Cannot validate ZIP entries for bucket " + bucketId, e);
        }
        return new ArchiveFactory().initInputNaturalOrderIterator(
                ArchiveFactory.ArchiveImplementation.ZIP, replicaManager.bucketFile(location));
    }

    private BucketEntity bucketEntity(UUID bucketId) {
        return bucketRepository.findById(bucketId)
                .orElseThrow(() -> {
                    log.warn("Bucket {} does not exist for requested operation", bucketId);
                    return new NoSuchElementException("Bucket not found: " + bucketId);
                });
    }
}
