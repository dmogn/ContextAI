package context.archive.service;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.BucketLocationEntity;
import context.archive.model.LocationId;
import context.archive.model.LocationState;
import context.archive.model.MediaEntity;
import context.archive.model.MediaLocationEntity;
import context.archive.repository.BucketLocationRepository;
import context.archive.repository.MediaLocationRepository;
import context.archive.service.io.FilePathStrategy;
import context.archive.service.io.StorageRegistry;
import context.archive.service.io.StorageService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.UncheckedIOException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@RequiredArgsConstructor
public class ReplicaManager {

    private final ArchiveConfig archiveConfig;
    private final StorageRegistry storageRegistry;
    private final MediaLocationRepository mediaLocationRepository;
    private final BucketLocationRepository bucketLocationRepository;
    private final AtomicInteger roundRobin = new AtomicInteger();

    public List<MediaLocationEntity> writeFile(UUID archiveId, MediaEntity media, byte[] bytes) {
        ConfigArchive archive = archive(archiveId);
        int replicas = archive.isMirroringEnabled() ? 2 : 1;
        List<StorageService> storages = storageRegistry.selectWriteStorages(archiveId, replicas, bytes.length);
        List<MediaLocationEntity> locations = new ArrayList<>(storages.size());
        List<UncheckedIOException> failures = new ArrayList<>();
        int available = 0;
        for (StorageService storage : storages) {
            MediaLocationEntity location = location(archiveId, media, storage);
            try {
                location.setFilePath(storage.write(media.getId(), bytes));
                location.setState(LocationState.AVAILABLE);
                available++;
            } catch (UncheckedIOException e) {
                location.setState(LocationState.MISSING);
                failures.add(e);
            }
            locations.add(location);
        }
        if (available == 0) {
            UncheckedIOException failure = new UncheckedIOException(
                    "Cannot write any file replica for media " + media.getId(), failures.get(0).getCause());
            failures.stream().skip(1).forEach(failure::addSuppressed);
            throw failure;
        }
        return locations;
    }

    public List<MediaLocationEntity> readLocations(UUID mediaId) {
        List<MediaLocationEntity> locations = new ArrayList<>(mediaLocationRepository
                .findByIdObjectIdOrderByIdStorageNameAsc(mediaId).stream()
                .filter(location -> location.getState() == LocationState.AVAILABLE)
                .toList());
        if (locations.size() > 1) {
            int rotation = roundRobin.getAndUpdate(current -> current == Integer.MAX_VALUE ? 0 : current + 1);
            Collections.rotate(locations, -Math.floorMod(rotation, locations.size()));
        }
        return locations;
    }

    public byte[] readLocation(MediaLocationEntity location) {
        return storageRegistry.storage(location.getArchiveId(), location.getId().getStorageName())
                .read(location.getFilePath());
    }

    public void markCorrupt(MediaLocationEntity location) {
        location.setState(LocationState.CORRUPT);
        location.setLastCheckedAt(LocalDateTime.now());
        mediaLocationRepository.save(location);
    }

    public List<BucketLocationEntity> readBucketLocations(UUID bucketId) {
        List<BucketLocationEntity> locations = new ArrayList<>(bucketLocationRepository
                .findByIdObjectIdOrderByIdStorageNameAsc(bucketId).stream()
                .filter(location -> location.getState() == LocationState.AVAILABLE)
                .toList());
        if (locations.size() > 1) {
            int rotation = roundRobin.getAndUpdate(current -> current == Integer.MAX_VALUE ? 0 : current + 1);
            Collections.rotate(locations, -Math.floorMod(rotation, locations.size()));
        }
        return locations;
    }

    public File bucketFile(BucketLocationEntity location) {
        return storageRegistry.storage(location.getArchiveId(), location.getId().getStorageName())
                .file(location.getFilePath());
    }

    public void markCorrupt(BucketLocationEntity location) {
        location.setState(LocationState.CORRUPT);
        location.setLastCheckedAt(LocalDateTime.now());
        bucketLocationRepository.save(location);
    }

    private MediaLocationEntity location(UUID archiveId, MediaEntity media, StorageService storage) {
        MediaLocationEntity location = new MediaLocationEntity();
        location.setId(new LocationId(media.getId(), storage.getStorage().getName()));
        location.setArchiveId(archiveId);
        location.setFilePath(FilePathStrategy.filePath(media.getId(), archiveConfig.getPathDepth()));
        location.setState(LocationState.MISSING);
        location.setLastCheckedAt(LocalDateTime.now());
        return location;
    }

    private ConfigArchive archive(UUID archiveId) {
        return archiveConfig.getArchives().stream()
                .filter(archive -> archive.getId().equals(archiveId))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Archive is not configured: " + archiveId));
    }
}
