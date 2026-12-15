package context.archive.service;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.Archive;
import context.archive.model.Bucket;
import context.archive.model.BucketEntity;
import context.archive.model.Storage;
import context.archive.repository.BucketRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.Iterator;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class FSArchiveServiceImpl implements ArchiveService {

    private final ArchiveConfig archiveConfig;
    private final BucketRepository bucketRepository;

    @Override
    public List<Archive> getArchives() {
        return archiveConfig.getArchives().stream()
                .map(archive -> Archive.builder()
                        .id(archive.getId())
                        .name(archive.getName())
                        .build())
                .toList();
    }

    @Override
    public List<Storage> getArchiveStorages(UUID archiveId) {
        return archive(archiveId).getStorages().stream()
                .map(storage -> new Storage(storage.getName(), storage.getPath(), storage.getMaxSize()))
                .toList();
    }

    @Override
    public Iterator<Bucket> bucketIterator(UUID archiveId) {
        archive(archiveId);
        return bucketRepository.findByArchiveIdOrderById(archiveId).stream()
                .map(FSArchiveServiceImpl::toBucket)
                .toList()
                .iterator();
    }

    static Bucket toBucket(BucketEntity entity) {
        return Bucket.builder()
                .id(entity.getId())
                .mediaCount(entity.getMediaCount())
                .size(entity.getSize())
                .build();
    }

    private ConfigArchive archive(UUID archiveId) {
        return archiveConfig.getArchives().stream()
                .filter(candidate -> candidate.getId().equals(archiveId))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Archive is not configured: " + archiveId));
    }
}
