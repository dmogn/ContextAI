package context.archive.service;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.Archive;
import context.archive.model.Bucket;
import context.archive.model.BucketEntity;
import context.archive.model.Storage;
import context.archive.repository.BucketRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Iterator;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class FSArchiveServiceImpl implements ArchiveService {

    private final ArchiveConfig archiveConfig;
    private final BucketRepository bucketRepository;

    @Override
    public List<Archive> getArchives() {
        List<Archive> archives = archiveConfig.getArchives().stream()
                .map(archive -> Archive.builder()
                        .id(archive.getId())
                        .name(archive.getName())
                        .build())
                .toList();
        log.debug("Returning {} configured archives", archives.size());
        return archives;
    }

    @Override
    public List<Storage> getArchiveStorages(UUID archiveId) {
        List<Storage> storages = archive(archiveId).getStorages().stream()
                .map(storage -> new Storage(storage.getName(), storage.getPath(), storage.getMaxSize()))
                .toList();
        log.debug("Returning {} storages for archive {}", storages.size(), archiveId);
        return storages;
    }

    @Override
    public Iterator<Bucket> bucketIterator(UUID archiveId) {
        archive(archiveId);
        List<Bucket> buckets = bucketRepository.findByArchiveIdOrderById(archiveId).stream()
                .map(FSArchiveServiceImpl::toBucket)
                .toList();
        log.debug("Returning iterator over {} buckets for archive {}", buckets.size(), archiveId);
        return buckets.iterator();
    }

    static Bucket toBucket(BucketEntity entity) {
        return Bucket.builder()
                .id(entity.getId())
                .mediaCount(entity.getMediaCount())
                .size(entity.getSize())
                .build();
    }

    private ConfigArchive archive(UUID archiveId) {
        if (archiveId == null) {
            log.warn("Null archive id in ArchiveService request");
            throw new IllegalArgumentException("Archive id cannot be null");
        }
        return archiveConfig.getArchives().stream()
                .filter(candidate -> candidate.getId().equals(archiveId))
                .findFirst()
                .orElseThrow(() -> {
                    log.warn("Archive {} is not configured", archiveId);
                    return new IllegalArgumentException("Archive is not configured: " + archiveId);
                });
    }
}
