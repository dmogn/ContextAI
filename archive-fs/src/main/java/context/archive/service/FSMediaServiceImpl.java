package context.archive.service;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.Bucket;
import context.archive.model.Media;
import context.archive.model.MediaEntity;
import context.archive.model.MediaLocationEntity;
import context.archive.model.MediaType;
import context.archive.model.StorageMode;
import context.archive.repository.MediaLocationRepository;
import context.archive.repository.MediaRepository;
import context.archive.service.io.Checksums;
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
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW;

@Service
@RequiredArgsConstructor
public class FSMediaServiceImpl implements MediaService {

    private final ArchiveConfig archiveConfig;
    private final MediaRepository mediaRepository;
    private final MediaLocationRepository mediaLocationRepository;
    private final MediaMapper mediaMapper;
    private final ArchiveLockManager archiveLockManager;
    private final ReplicaManager replicaManager;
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
        throw new IllegalStateException("ZIP storage is not implemented for media " + media.getId());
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
            return transaction.execute(status -> action.get());
        });
    }

    @Override
    public byte[] getContent(UUID mediaId) {
        if (mediaId == null) {
            throw new IllegalArgumentException("Media id cannot be null");
        }
        MediaEntity entity = mediaRepository.findById(mediaId)
                .orElseThrow(() -> new NoSuchElementException("Media not found: " + mediaId));
        return archiveLockManager.withArchiveLock(entity.getArchiveId(), () -> readContent(entity));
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
        if (entity.getStorageMode() != StorageMode.FILE) {
            throw new IllegalStateException("ZIP content is not implemented for media " + entity.getId());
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
        //TODO
        throw new IllegalStateException("Not yet implemented");
    }

    @Override
    public Optional<Bucket> getBucketMetadata(UUID bucketId) {
        return Optional.empty();
    }

    @Override
    public Iterator<Pair<Media, byte[]>> mediaIteratorInNaturalOrder(Bucket bucket) {
        return new FSBucketNOIterator(bucket, mediaRepository);
    }
}
