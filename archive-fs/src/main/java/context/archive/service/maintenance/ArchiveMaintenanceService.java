package context.archive.service.maintenance;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.LocationId;
import context.archive.model.LocationState;
import context.archive.model.MaintenanceOperation;
import context.archive.model.MediaEntity;
import context.archive.model.MediaLocationEntity;
import context.archive.model.Storage;
import context.archive.model.StorageMode;
import context.archive.repository.BucketLocationRepository;
import context.archive.repository.BucketRepository;
import context.archive.repository.MediaLocationRepository;
import context.archive.repository.MediaRepository;
import context.archive.service.ArchiveLockManager;
import context.archive.service.bucket.ActiveBucketManager;
import context.archive.service.io.Checksums;
import context.archive.service.io.FilePathStrategy;
import context.archive.service.io.StorageRegistry;
import context.archive.service.io.StorageService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.apache.commons.compress.archivers.zip.ZipArchiveInputStream;
import org.apache.commons.compress.archivers.zip.ZipArchiveOutputStream;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

@Service
@RequiredArgsConstructor
@Slf4j
public class ArchiveMaintenanceService {

    private static final Pattern MANAGED_NAME = Pattern.compile(
            "^([0-9a-f]{32})(\\.bin|\\.zip)((?:\\.tmp-.*)|(?:\\.recovery-.*\\.tmp))?$");

    private final ArchiveConfig archiveConfig;
    private final MediaRepository mediaRepository;
    private final MediaLocationRepository mediaLocationRepository;
    private final BucketRepository bucketRepository;
    private final BucketLocationRepository bucketLocationRepository;
    private final StorageRegistry storageRegistry;
    private final ActiveBucketManager activeBucketManager;
    private final ArchiveLockManager archiveLockManager;
    private final MaintenanceLogger maintenanceLogger;
    private final PlatformTransactionManager transactionManager;
    private final Clock clock;

    public MaintenanceReport inventory(UUID archiveId, InventoryOptions options) {
        if (options == null) {
            throw new IllegalArgumentException("Inventory options cannot be null");
        }
        archive(archiveId);
        return execute(archiveId, MaintenanceOperation.INVENTORY, result -> inventory(archiveId, options, result));
    }

    public MaintenanceReport rewrite(UUID archiveId) {
        archive(archiveId);
        return execute(archiveId, MaintenanceOperation.REWRITE, result -> rewrite(archiveId, result));
    }

    public MaintenanceReport rebalance(UUID archiveId) {
        archive(archiveId);
        return execute(archiveId, MaintenanceOperation.REBALANCE, result -> rebalance(archiveId, result));
    }

    private MaintenanceReport execute(UUID archiveId, MaintenanceOperation operation,
                                      Consumer<ReportBuilder> action) {
        log.info("Starting maintenance operation {} for archive {}", operation, archiveId);
        archiveLockManager.rejectIfIteratorOwnedByCurrentThread(archiveId);
        return archiveLockManager.withArchiveLock(archiveId, () -> {
            UUID logId = maintenanceLogger.start(archiveId, operation);
            ReportBuilder result = new ReportBuilder();
            long started = System.nanoTime();
            try {
                activeBucketManager.closeForArchive(archiveId);
                action.accept(result);
            } catch (RuntimeException e) {
                log.error("Maintenance operation {} failed unexpectedly for archive {}", operation, archiveId, e);
                result.error(null, null, e);
            }
            MaintenanceReport report = result.build();
            maintenanceLogger.finish(logId, report);
            long durationMs = (System.nanoTime() - started) / 1_000_000;
            if (report.errors().isEmpty()) {
                log.info("Maintenance operation {} completed for archive {} in {} ms: {}", operation, archiveId, durationMs, report);
            } else {
                log.warn("Maintenance operation {} completed with {} error(s) for archive {} in {} ms: {}",
                        operation, report.errors().size(), archiveId, durationMs, report);
            }
            return report;
        });
    }

    private void inventory(UUID archiveId, InventoryOptions options, ReportBuilder result) {
        List<MediaEntity> archiveMedia = mediaRepository.findAll().stream()
                .filter(media -> media.getArchiveId().equals(archiveId))
                .toList();
        Map<UUID, MediaEntity> fileMedia = new HashMap<>();
        Map<UUID, List<MediaEntity>> bucketMedia = new HashMap<>();
        for (MediaEntity media : archiveMedia) {
            if (media.getStorageMode() == StorageMode.FILE) {
                fileMedia.put(media.getId(), media);
            } else if (media.getStorageMode() == StorageMode.ZIP) {
                bucketMedia.computeIfAbsent(media.getBucketId(), ignored -> new ArrayList<>()).add(media);
            }
        }
        Map<UUID, BucketEntity> buckets = new HashMap<>();
        bucketRepository.findByArchiveIdOrderById(archiveId).forEach(bucket -> buckets.put(bucket.getId(), bucket));
        List<MediaLocationEntity> mediaLocations = new ArrayList<>(mediaLocationRepository.findAll().stream()
                .filter(location -> location.getArchiveId().equals(archiveId))
                .sorted(Comparator.comparing(location -> location.getId().getObjectId()))
                .toList());
        List<BucketLocationEntity> bucketLocations = new ArrayList<>(bucketLocationRepository.findAll().stream()
                .filter(location -> location.getArchiveId().equals(archiveId))
                .sorted(Comparator.comparing(location -> location.getId().getObjectId()))
                .toList());

        Set<Path> retainedDuplicatePaths = actualizeInventoryPaths(
                archiveId, fileMedia, buckets, mediaLocations, bucketLocations, result);
        for (MediaLocationEntity location : mediaLocations) {
            inspectMediaLocation(fileMedia.get(location.getId().getObjectId()), location, options, result);
        }
        for (BucketLocationEntity location : bucketLocations) {
            inspectBucketLocation(buckets.get(location.getId().getObjectId()),
                    bucketMedia.getOrDefault(location.getId().getObjectId(), List.of()), location, options, result);
        }
        if (options.repairMissingReplicas()) {
            repairMediaLocations(mediaLocations, fileMedia, result);
            repairBucketLocations(bucketLocations, buckets, bucketMedia, result);
        }

        Set<Path> expectedPaths = new HashSet<>();
        for (MediaLocationEntity location : mediaLocations) {
            expectedPaths.add(path(location.getArchiveId(), location.getId().getStorageName(), location.getFilePath()));
        }
        for (BucketLocationEntity location : bucketLocations) {
            expectedPaths.add(path(location.getArchiveId(), location.getId().getStorageName(), location.getFilePath()));
        }
        for (Storage storage : archive(archiveId).getStorages()) {
            scanStorage(storageRegistry.storage(archiveId, storage.getName()), expectedPaths,
                    retainedDuplicatePaths, options, result);
        }
    }

    private Set<Path> actualizeInventoryPaths(UUID archiveId, Map<UUID, MediaEntity> fileMedia,
                                              Map<UUID, BucketEntity> buckets,
                                              List<MediaLocationEntity> mediaLocations,
                                              List<BucketLocationEntity> bucketLocations, ReportBuilder result) {
        Set<Path> retainedDuplicatePaths = new HashSet<>();
        Map<LocationId, MediaLocationEntity> mediaById = new HashMap<>();
        mediaLocations.forEach(location -> mediaById.put(location.getId(), location));
        Map<LocationId, BucketLocationEntity> bucketsById = new HashMap<>();
        bucketLocations.forEach(location -> bucketsById.put(location.getId(), location));
        for (Storage configured : archive(archiveId).getStorages()) {
            StorageService storage = storageRegistry.storage(archiveId, configured.getName());
            Map<UUID, List<Path>> standalonePaths = new HashMap<>();
            Map<UUID, List<Path>> zipPaths = new HashMap<>();
            try (Stream<Path> paths = Files.walk(storage.getRoot())) {
                paths.filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                        .sorted()
                        .forEach(path -> {
                            ManagedName managed = managedName(path.getFileName().toString());
                            if (managed == null || managed.temporary()) {
                                return;
                            }
                            String fileName = path.getFileName().toString();
                            if (fileName.endsWith(".bin") && fileMedia.containsKey(managed.id())) {
                                standalonePaths.computeIfAbsent(managed.id(), ignored -> new ArrayList<>()).add(path);
                            } else if (fileName.endsWith(".zip") && buckets.containsKey(managed.id())) {
                                zipPaths.computeIfAbsent(managed.id(), ignored -> new ArrayList<>()).add(path);
                            }
                        });
            } catch (IOException e) {
                result.error(null, configured.getName(), e);
            }
            standalonePaths.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
                String storageName = configured.getName();
                LocationId id = new LocationId(entry.getKey(), storageName);
                MediaLocationEntity location = mediaById.computeIfAbsent(id, ignored -> {
                    MediaLocationEntity created = new MediaLocationEntity();
                    created.setId(id);
                    created.setArchiveId(archiveId);
                    created.setState(LocationState.MISSING);
                    created.setLastCheckedAt(LocalDateTime.now(clock));
                    mediaLocations.add(created);
                    return created;
                });
                Path selected = selectActualPath(storage, entry.getValue(), location.getFilePath());
                entry.getValue().stream()
                        .filter(candidate -> !candidate.equals(selected))
                        .map(candidate -> candidate.toAbsolutePath().normalize())
                        .forEach(retainedDuplicatePaths::add);
                String actualPath = relativePath(storage, selected);
                if (!actualPath.equals(location.getFilePath())) {
                    log.info("Inventory actualizes location path for object {} on storage {}: {} -> {}",
                            location.getId().getObjectId(), storageName, location.getFilePath(), actualPath);
                    location.setFilePath(actualPath);
                    result.updated++;
                }
                location.setLastCheckedAt(LocalDateTime.now(clock));
                mediaLocationRepository.save(location);
            });
            zipPaths.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
                String storageName = configured.getName();
                LocationId id = new LocationId(entry.getKey(), storageName);
                BucketLocationEntity location = bucketsById.computeIfAbsent(id, ignored -> {
                    BucketLocationEntity created = new BucketLocationEntity();
                    created.setId(id);
                    created.setArchiveId(archiveId);
                    created.setState(LocationState.MISSING);
                    created.setLastCheckedAt(LocalDateTime.now(clock));
                    bucketLocations.add(created);
                    return created;
                });
                Path selected = selectActualPath(storage, entry.getValue(), location.getFilePath());
                entry.getValue().stream()
                        .filter(candidate -> !candidate.equals(selected))
                        .map(candidate -> candidate.toAbsolutePath().normalize())
                        .forEach(retainedDuplicatePaths::add);
                String actualPath = relativePath(storage, selected);
                if (!actualPath.equals(location.getFilePath())) {
                    log.info("Inventory actualizes location path for object {} on storage {}: {} -> {}",
                            location.getId().getObjectId(), storageName, location.getFilePath(), actualPath);
                    location.setFilePath(actualPath);
                    result.updated++;
                }
                location.setLastCheckedAt(LocalDateTime.now(clock));
                bucketLocationRepository.save(location);
            });
        }
        return retainedDuplicatePaths;
    }

    private static Path selectActualPath(StorageService storage, List<Path> candidates, String storedPath) {
        if (storedPath != null) {
            for (Path candidate : candidates) {
                if (relativePath(storage, candidate).equals(storedPath)) {
                    return candidate;
                }
            }
        }
        return candidates.get(0);
    }

    private static String relativePath(StorageService storage, Path path) {
        return storage.getRoot().relativize(path.toAbsolutePath().normalize()).toString().replace('\\', '/');
    }

    private void inspectMediaLocation(MediaEntity media, MediaLocationEntity location,
                                      InventoryOptions options, ReportBuilder result) {
        result.scanned++;
        String storageName = location.getId().getStorageName();
        UUID objectId = location.getId().getObjectId();
        if (media == null) {
            result.error(objectId, storageName, "Media metadata not found");
            return;
        }
        StorageService storage = storageRegistry.storage(location.getArchiveId(), storageName);
        Path path = storage.file(location.getFilePath()).toPath();
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            if (!options.repairMissingReplicas()) {
                result.error(objectId, storageName, "File does not exist: " + path);
            }
            updateMediaLocation(location, LocationState.MISSING, result);
            return;
        }
        if (!options.verifyContent() && !options.verifyChecksums()) {
            updateMediaLocation(location, LocationState.AVAILABLE, result);
            return;
        }
        try {
            byte[] bytes = storage.read(location.getFilePath());
            if (options.verifyChecksums() && !Checksums.matches(bytes, media.getChecksum())) {
                throw new IOException("Checksum mismatch for media " + media.getId());
            }
            updateMediaLocation(location, LocationState.AVAILABLE, result);
        } catch (RuntimeException | IOException e) {
            if (!options.repairMissingReplicas()) {
                result.error(objectId, storageName, e);
            }
            updateMediaLocation(location, LocationState.CORRUPT, result);
        }
    }

    private void inspectBucketLocation(BucketEntity bucket, List<MediaEntity> expectedMedia,
                                       BucketLocationEntity location, InventoryOptions options, ReportBuilder result) {
        result.scanned++;
        String storageName = location.getId().getStorageName();
        UUID objectId = location.getId().getObjectId();
        if (bucket == null) {
            result.error(objectId, storageName, "Bucket metadata not found");
            return;
        }
        StorageService storage = storageRegistry.storage(location.getArchiveId(), storageName);
        Path path = storage.file(location.getFilePath()).toPath();
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            if (!options.repairMissingReplicas()) {
                result.error(objectId, storageName, "File does not exist: " + path);
            }
            updateBucketLocation(location, LocationState.MISSING, result);
            return;
        }
        boolean inspect = options.openArchives() || options.verifyContent() || options.verifyChecksums();
        if (!inspect) {
            updateBucketLocation(location, LocationState.AVAILABLE, result);
            return;
        }
        try {
            Map<String, MediaEntity> expected = expectedEntries(expectedMedia);
            Set<String> orphans = readZip(path, expected, options.verifyChecksums(), options.openArchives(), result);
            if (options.openArchives() && options.deleteOrphans() && !orphans.isEmpty()) {
                rebuildZip(path, orphans);
                readZip(path, expected, options.verifyChecksums(), false, null);
                location.setPhysicalEntryCount(countZipEntries(path));
                result.skipped -= orphans.size();
                result.updated++;
            }
            updateBucketLocation(location, LocationState.AVAILABLE, result);
        } catch (RuntimeException | IOException e) {
            if (!options.repairMissingReplicas()) {
                result.error(objectId, storageName, e);
            }
            updateBucketLocation(location, LocationState.CORRUPT, result);
        }
    }

    private void repairMediaLocations(List<MediaLocationEntity> locations, Map<UUID, MediaEntity> media,
                                      ReportBuilder result) {
        for (MediaLocationEntity target : locations) {
            if (target.getState() == LocationState.AVAILABLE) {
                continue;
            }
            UUID mediaId = target.getId().getObjectId();
            MediaEntity entity = media.get(mediaId);
            if (entity == null) {
                continue;
            }
            boolean repaired = false;
            for (MediaLocationEntity source : locations) {
                if (source.getState() != LocationState.AVAILABLE
                        || !source.getId().getObjectId().equals(mediaId)
                        || source.getId().getStorageName().equals(target.getId().getStorageName())) {
                    continue;
                }
                try {
                    repairMediaReplica(entity, source, target);
                    repaired = true;
                    break;
                } catch (RuntimeException | IOException e) {
                    markInvalidMediaSource(entity, source, result);
                    result.error(mediaId, target.getId().getStorageName(), e);
                }
            }
            if (!repaired) {
                result.error(mediaId, target.getId().getStorageName(), "No healthy replica available for repair");
            } else {
                result.repaired++;
                log.info("Maintenance repaired replica for object {} on storage {}",
                        target.getId().getObjectId(), target.getId().getStorageName());
                updateMediaLocation(target, LocationState.AVAILABLE, result);
            }
        }
    }

    private void markInvalidMediaSource(MediaEntity media, MediaLocationEntity source, ReportBuilder result) {
        try {
            StorageService storage = storageRegistry.storage(source.getArchiveId(), source.getId().getStorageName());
            if (!Checksums.matches(storage.read(source.getFilePath()), media.getChecksum())) {
                updateMediaLocation(source, LocationState.CORRUPT, result);
            }
        } catch (RuntimeException e) {
            updateMediaLocation(source, LocationState.CORRUPT, result);
        }
    }

    private void repairMediaReplica(MediaEntity media, MediaLocationEntity source, MediaLocationEntity target)
            throws IOException {
        StorageService sourceStorage = storageRegistry.storage(source.getArchiveId(), source.getId().getStorageName());
        StorageService targetStorage = storageRegistry.storage(target.getArchiveId(), target.getId().getStorageName());
        Path sourcePath = sourceStorage.file(source.getFilePath()).toPath();
        Path targetPath = targetStorage.file(target.getFilePath()).toPath();
        byte[] sourceBytes = sourceStorage.read(source.getFilePath());
        if (!Checksums.matches(sourceBytes, media.getChecksum())) {
            throw new IOException("Checksum mismatch for source media " + media.getId());
        }
        ensureTargetCapacity(targetStorage, targetPath, sourceBytes.length);
        copyChecked(sourcePath, targetPath, true, path -> {
            if (!Checksums.matches(Files.readAllBytes(path), media.getChecksum())) {
                throw new IOException("Checksum mismatch for repaired media " + media.getId());
            }
        });
    }

    private void repairBucketLocations(List<BucketLocationEntity> locations, Map<UUID, BucketEntity> buckets,
                                       Map<UUID, List<MediaEntity>> bucketMedia, ReportBuilder result) {
        for (BucketLocationEntity target : locations) {
            if (target.getState() == LocationState.AVAILABLE) {
                continue;
            }
            UUID bucketId = target.getId().getObjectId();
            if (!buckets.containsKey(bucketId)) {
                continue;
            }
            boolean repaired = false;
            for (BucketLocationEntity source : locations) {
                if (source.getState() != LocationState.AVAILABLE
                        || !source.getId().getObjectId().equals(bucketId)
                        || source.getId().getStorageName().equals(target.getId().getStorageName())) {
                    continue;
                }
                try {
                    repairBucketReplica(expectedEntries(bucketMedia.getOrDefault(bucketId, List.of())), source, target);
                    repaired = true;
                    break;
                } catch (RuntimeException | IOException e) {
                    markInvalidBucketSource(expectedEntries(bucketMedia.getOrDefault(bucketId, List.of())), source, result);
                    result.error(bucketId, target.getId().getStorageName(), e);
                }
            }
            if (!repaired) {
                result.error(bucketId, target.getId().getStorageName(), "No healthy replica available for repair");
            } else {
                result.repaired++;
                log.info("Maintenance repaired ZIP replica for bucket {} on storage {}",
                        target.getId().getObjectId(), target.getId().getStorageName());
                updateBucketLocation(target, LocationState.AVAILABLE, result);
            }
        }
    }

    private void markInvalidBucketSource(Map<String, MediaEntity> expected, BucketLocationEntity source,
                                         ReportBuilder result) {
        try {
            StorageService storage = storageRegistry.storage(source.getArchiveId(), source.getId().getStorageName());
            readZip(storage.file(source.getFilePath()).toPath(), expected, true, false, null);
        } catch (RuntimeException | IOException e) {
            updateBucketLocation(source, LocationState.CORRUPT, result);
        }
    }

    private void repairBucketReplica(Map<String, MediaEntity> expected, BucketLocationEntity source,
                                     BucketLocationEntity target) throws IOException {
        StorageService sourceStorage = storageRegistry.storage(source.getArchiveId(), source.getId().getStorageName());
        StorageService targetStorage = storageRegistry.storage(target.getArchiveId(), target.getId().getStorageName());
        Path sourcePath = sourceStorage.file(source.getFilePath()).toPath();
        Path targetPath = targetStorage.file(target.getFilePath()).toPath();
        readZip(sourcePath, expected, true, false, null);
        long size = Files.size(sourcePath);
        ensureTargetCapacity(targetStorage, targetPath, size);
        copyChecked(sourcePath, targetPath, true, path -> readZip(path, expected, true, false, null));
        target.setPhysicalEntryCount(countZipEntries(targetPath));
    }

    private void scanStorage(StorageService storage, Set<Path> expectedPaths, Set<Path> retainedDuplicatePaths,
                             InventoryOptions options, ReportBuilder result) {
        try (Stream<Path> paths = Files.walk(storage.getRoot())) {
            for (Path path : paths.filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)).toList()) {
                if (expectedPaths.contains(path.toAbsolutePath().normalize())) {
                    continue;
                }
                result.scanned++;
                if (retainedDuplicatePaths.contains(path.toAbsolutePath().normalize())) {
                    result.skipped++;
                    continue;
                }
                String storageName = storage.getStorage().getName();
                ManagedName managed = managedName(path.getFileName().toString());
                if (managed == null) {
                    result.skipped++;
                    continue;
                }
                if (!options.deleteOrphans()) {
                    result.skipped++;
                    continue;
                }
                try {
                    Files.delete(path);
                    result.deleted++;
                    log.info("Inventory deleted orphan file {} on storage {}", path, storageName);
                } catch (IOException e) {
                    result.error(managed.id(), storageName, e);
                }
            }
        } catch (IOException e) {
            result.error(null, storage.getStorage().getName(), e);
        }
    }

    private void rewrite(UUID archiveId, ReportBuilder result) {
        Map<UUID, MediaEntity> fileMedia = new HashMap<>();
        Map<UUID, List<MediaEntity>> bucketMedia = new HashMap<>();
        for (MediaEntity media : mediaRepository.findAll()) {
            if (!media.getArchiveId().equals(archiveId)) {
                continue;
            }
            if (media.getStorageMode() == StorageMode.FILE) {
                fileMedia.put(media.getId(), media);
            } else if (media.getStorageMode() == StorageMode.ZIP) {
                bucketMedia.computeIfAbsent(media.getBucketId(), ignored -> new ArrayList<>()).add(media);
            }
        }
        for (MediaLocationEntity location : mediaLocationRepository.findAll()) {
            if (!location.getArchiveId().equals(archiveId)) {
                continue;
            }
            result.scanned++;
            if (location.getState() == LocationState.MISSING) {
                result.skipped++;
                continue;
            }
            MediaEntity media = fileMedia.get(location.getId().getObjectId());
            if (media == null) {
                result.error(location.getId().getObjectId(), location.getId().getStorageName(),
                        "Media metadata not found");
                continue;
            }
            try {
                StorageService storage = storageRegistry.storage(archiveId, location.getId().getStorageName());
                byte[] bytes = storage.read(location.getFilePath());
                verifyMediaBytes(media, bytes);
                storage.replace(location.getFilePath(), bytes);
                verifyMediaBytes(media, storage.read(location.getFilePath()));
                result.updated++;
            } catch (RuntimeException | IOException e) {
                result.error(media.getId(), location.getId().getStorageName(), e);
            }
        }
        for (BucketLocationEntity location : bucketLocationRepository.findAll()) {
            if (!location.getArchiveId().equals(archiveId)) {
                continue;
            }
            result.scanned++;
            if (location.getState() == LocationState.MISSING) {
                result.skipped++;
                continue;
            }
            UUID bucketId = location.getId().getObjectId();
            Map<String, MediaEntity> expected = expectedEntries(bucketMedia.getOrDefault(bucketId, List.of()));
            try {
                StorageService storage = storageRegistry.storage(archiveId, location.getId().getStorageName());
                byte[] bytes = storage.read(location.getFilePath());
                readZip(storage.file(location.getFilePath()).toPath(), expected,
                        archiveConfig.isVerifyChecksum(), false, null);
                storage.replace(location.getFilePath(), bytes);
                readZip(storage.file(location.getFilePath()).toPath(), expected,
                        archiveConfig.isVerifyChecksum(), false, null);
                result.updated++;
            } catch (RuntimeException | IOException e) {
                result.error(bucketId, location.getId().getStorageName(), e);
            }
        }
    }

    private void rebalance(UUID archiveId, ReportBuilder result) {
        List<MediaEntity> archiveMedia = mediaRepository.findAll().stream()
                .filter(media -> media.getArchiveId().equals(archiveId))
                .toList();
        Map<UUID, MediaEntity> fileMedia = new HashMap<>();
        Map<UUID, List<MediaEntity>> bucketMedia = new HashMap<>();
        for (MediaEntity media : archiveMedia) {
            if (media.getStorageMode() == StorageMode.FILE) {
                fileMedia.put(media.getId(), media);
            } else if (media.getStorageMode() == StorageMode.ZIP) {
                bucketMedia.computeIfAbsent(media.getBucketId(), ignored -> new ArrayList<>()).add(media);
            }
        }
        List<MediaLocationEntity> mediaLocations = new ArrayList<>(mediaLocationRepository.findAll().stream()
                .filter(location -> location.getArchiveId().equals(archiveId)).toList());
        List<BucketLocationEntity> bucketLocations = new ArrayList<>(bucketLocationRepository.findAll().stream()
                .filter(location -> location.getArchiveId().equals(archiveId)).toList());

        for (Storage configured : archive(archiveId).getStorages()) {
            if (configured.getMaxSize() == null) {
                continue;
            }
            StorageService source = storageRegistry.storage(archiveId, configured.getName());
            long used = source.usedBytes();
            if (used < configured.getMaxSize()) {
                continue;
            }
            log.info("Storage {} reached max-size for archive {}: used={}, max={}",
                    configured.getName(), archiveId, used, configured.getMaxSize());
            long targetFill = (long) (configured.getMaxSize() * archiveConfig.getRebalanceTargetFillRatio());
            boolean stop = false;
            while (used > targetFill && !stop) {
                List<MediaLocationEntity> mediaCandidates = mediaLocations.stream()
                        .filter(location -> location.getId().getStorageName().equals(configured.getName()))
                        .sorted(Comparator.comparing(location -> location.getId().getObjectId()))
                        .toList();
                List<BucketLocationEntity> bucketCandidates = bucketLocations.stream()
                        .filter(location -> location.getId().getStorageName().equals(configured.getName()))
                        .sorted(Comparator.comparing(location -> location.getId().getObjectId()))
                        .toList();
                if (mediaCandidates.isEmpty() && bucketCandidates.isEmpty()) {
                    break;
                }
                boolean moved = false;
                for (MediaLocationEntity location : mediaCandidates) {
                    MediaEntity media = fileMedia.get(location.getId().getObjectId());
                    if (media == null) {
                        result.error(location.getId().getObjectId(), configured.getName(), "Media metadata not found");
                        continue;
                    }
                    MoveOutcome outcome = moveMediaReplica(archiveId, media, location, mediaLocations,
                            bucketLocations, result);
                    if (outcome.moved()) {
                        moved = true;
                        stop = outcome.stopSource();
                        break;
                    }
                }
                if (!moved && !stop) {
                    for (BucketLocationEntity location : bucketCandidates) {
                        MoveOutcome outcome = moveBucketReplica(archiveId,
                                expectedEntries(bucketMedia.getOrDefault(location.getId().getObjectId(), List.of())),
                                location, mediaLocations, bucketLocations, result);
                        if (outcome.moved()) {
                            moved = true;
                            stop = outcome.stopSource();
                            break;
                        }
                    }
                }
                if (!moved) {
                    break;
                }
                used = source.usedBytes();
            }
        }
    }

    private MoveOutcome moveMediaReplica(UUID archiveId, MediaEntity media, MediaLocationEntity source,
                                         List<MediaLocationEntity> mediaLocations,
                                         List<BucketLocationEntity> bucketLocations, ReportBuilder result) {
        String sourceName = source.getId().getStorageName();
        try {
            StorageService sourceStorage = storageRegistry.storage(archiveId, sourceName);
            Path sourcePath = sourceStorage.file(source.getFilePath()).toPath();
            long size = Files.size(sourcePath);
            StorageService destination = destination(archiveId, sourceName, source.getId().getObjectId(),
                    size, mediaLocations, bucketLocations, result);
            if (destination == null) {
                result.skipped++;
                return new MoveOutcome(false, false);
            }
            if (!Checksums.matches(Files.readAllBytes(sourcePath), media.getChecksum())) {
                throw new IOException("Checksum mismatch for source media " + media.getId());
            }
            Path destinationPath = destination.file(source.getFilePath()).toPath();
            copyChecked(sourcePath, destinationPath, false, path -> {
                if (!Checksums.matches(Files.readAllBytes(path), media.getChecksum())) {
                    throw new IOException("Checksum mismatch for rebalanced media " + media.getId());
                }
            });
            MediaLocationEntity moved = copyMediaLocation(source, destination.getStorage().getName());
            moveMediaLocation(source, moved);
            log.info("Rebalanced Media {} from storage {} to storage {}",
                    media.getId(), sourceName, destination.getStorage().getName());
            mediaLocations.remove(source);
            mediaLocations.add(moved);
            result.updated++;
            try {
                Files.delete(sourcePath);
            } catch (IOException e) {
                result.error(media.getId(), sourceName, e);
                return new MoveOutcome(true, true);
            }
            return new MoveOutcome(true, false);
        } catch (RuntimeException | IOException e) {
            result.error(media.getId(), sourceName, e);
            return new MoveOutcome(false, false);
        }
    }

    private MoveOutcome moveBucketReplica(UUID archiveId, Map<String, MediaEntity> expected,
                                          BucketLocationEntity source, List<MediaLocationEntity> mediaLocations,
                                          List<BucketLocationEntity> bucketLocations, ReportBuilder result) {
        String sourceName = source.getId().getStorageName();
        UUID bucketId = source.getId().getObjectId();
        try {
            StorageService sourceStorage = storageRegistry.storage(archiveId, sourceName);
            Path sourcePath = sourceStorage.file(source.getFilePath()).toPath();
            long size = Files.size(sourcePath);
            StorageService destination = destination(archiveId, sourceName, bucketId, size,
                    mediaLocations, bucketLocations, result);
            if (destination == null) {
                result.skipped++;
                return new MoveOutcome(false, false);
            }
            readZip(sourcePath, expected, true, false, null);
            Path destinationPath = destination.file(source.getFilePath()).toPath();
            copyChecked(sourcePath, destinationPath, false, path -> readZip(path, expected, true, false, null));
            BucketLocationEntity moved = copyBucketLocation(source, destination.getStorage().getName());
            moved.setPhysicalEntryCount(countZipEntries(destinationPath));
            moveBucketLocation(source, moved);
            log.info("Rebalanced ZIP bucket {} from storage {} to storage {}",
                    bucketId, sourceName, destination.getStorage().getName());
            bucketLocations.remove(source);
            bucketLocations.add(moved);
            result.updated++;
            try {
                Files.delete(sourcePath);
            } catch (IOException e) {
                result.error(bucketId, sourceName, e);
                return new MoveOutcome(true, true);
            }
            return new MoveOutcome(true, false);
        } catch (RuntimeException | IOException e) {
            result.error(bucketId, sourceName, e);
            return new MoveOutcome(false, false);
        }
    }

    private StorageService destination(UUID archiveId, String sourceName, UUID objectId, long size,
                                       List<MediaLocationEntity> mediaLocations,
                                       List<BucketLocationEntity> bucketLocations, ReportBuilder result) {
        Set<String> occupied = new HashSet<>();
        occupied.add(sourceName);
        mediaLocations.stream().filter(location -> location.getId().getObjectId().equals(objectId))
                .forEach(location -> occupied.add(location.getId().getStorageName()));
        bucketLocations.stream().filter(location -> location.getId().getObjectId().equals(objectId))
                .forEach(location -> occupied.add(location.getId().getStorageName()));
        for (Storage candidate : archive(archiveId).getStorages()) {
            if (occupied.contains(candidate.getName())) {
                continue;
            }
            StorageService storage = storageRegistry.storage(archiveId, candidate.getName());
            try {
                if (storage.remainingCapacity() >= size) {
                    return storage;
                }
            } catch (RuntimeException e) {
                result.skipped++;
                result.error(objectId, candidate.getName(), e);
            }
        }
        return null;
    }

    private void moveMediaLocation(MediaLocationEntity source, MediaLocationEntity destination) {
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            mediaLocationRepository.delete(source);
            mediaLocationRepository.save(destination);
        });
    }

    private void moveBucketLocation(BucketLocationEntity source, BucketLocationEntity destination) {
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            bucketLocationRepository.delete(source);
            bucketLocationRepository.save(destination);
        });
    }

    private void updateMediaLocation(MediaLocationEntity location, LocationState state, ReportBuilder result) {
        if (location.getState() != state) {
            location.setState(state);
            result.updated++;
        }
        location.setLastCheckedAt(LocalDateTime.now(clock));
        mediaLocationRepository.save(location);
    }

    private void touchMediaLocation(MediaLocationEntity location) {
        location.setLastCheckedAt(LocalDateTime.now(clock));
        mediaLocationRepository.save(location);
    }

    private void updateBucketLocation(BucketLocationEntity location, LocationState state, ReportBuilder result) {
        if (location.getState() != state) {
            location.setState(state);
            result.updated++;
        }
        location.setLastCheckedAt(LocalDateTime.now(clock));
        bucketLocationRepository.save(location);
    }

    private void touchBucketLocation(BucketLocationEntity location) {
        location.setLastCheckedAt(LocalDateTime.now(clock));
        bucketLocationRepository.save(location);
    }

    private void verifyMediaBytes(MediaEntity media, byte[] bytes) throws IOException {
        if (archiveConfig.isVerifyChecksum() && !Checksums.matches(bytes, media.getChecksum())) {
            throw new IOException("Checksum mismatch for media " + media.getId());
        }
    }

    private static Map<String, MediaEntity> expectedEntries(List<MediaEntity> media) {
        Map<String, MediaEntity> expected = new LinkedHashMap<>();
        for (MediaEntity entity : media) {
            expected.put(FilePathStrategy.entryName(entity.getId()), entity);
        }
        return expected;
    }

    private static Set<String> readZip(Path path, Map<String, MediaEntity> expected, boolean verifyChecksums,
                                       boolean inspectOrphans, ReportBuilder result) throws IOException {
        Set<String> found = new HashSet<>();
        Set<String> orphans = new HashSet<>();
        try (ZipFile zip = new ZipFile(path.toFile())) {
            Enumeration<? extends ZipEntry> entries = zip.entries();
            while (entries.hasMoreElements()) {
                ZipEntry entry = entries.nextElement();
                String name = entry.getName();
                byte[] bytes;
                try (InputStream input = zip.getInputStream(entry)) {
                    bytes = input.readAllBytes();
                }
                MediaEntity media = expected.get(name);
                if (media != null) {
                    if (!found.add(name)) {
                        throw new IOException("Duplicate ZIP entry " + name + " in " + path);
                    }
                    if (verifyChecksums && !Checksums.matches(bytes, media.getChecksum())) {
                        throw new IOException("Checksum mismatch for media " + media.getId() + " in " + path);
                    }
                } else if (inspectOrphans && managedEntry(name)) {
                    orphans.add(name);
                    if (result != null) {
                        result.skipped++;
                    }
                } else if (inspectOrphans && result != null) {
                    result.skipped++;
                }
            }
        }
        if (!found.equals(expected.keySet())) {
            Set<String> missing = new HashSet<>(expected.keySet());
            missing.removeAll(found);
            throw new IOException("ZIP " + path + " is missing media entries " + missing);
        }
        return orphans;
    }

    private static boolean managedEntry(String name) {
        return name.matches("[0-9a-f]{32}");
    }

    private static long countZipEntries(Path path) throws IOException {
        long count = 0;
        try (InputStream file = Files.newInputStream(path);
             ZipArchiveInputStream input = new ZipArchiveInputStream(file)) {
            while (input.getNextEntry() != null) {
                count = Math.incrementExact(count);
                input.transferTo(OutputStream.nullOutputStream());
            }
        }
        return count;
    }

    private static void rebuildZip(Path target, Set<String> removedEntries) throws IOException {
        Path temporary = null;
        log.info("Rebuilding ZIP {} to remove {} orphan entries", target, removedEntries.size());
        try {
            Files.createDirectories(target.getParent());
            temporary = Files.createTempFile(target.getParent(), target.getFileName() + ".tmp-", "");
            try (InputStream file = Files.newInputStream(target);
                 ZipArchiveInputStream input = new ZipArchiveInputStream(file);
                 OutputStream temporaryFile = Files.newOutputStream(temporary);
                 ZipArchiveOutputStream output = new ZipArchiveOutputStream(temporaryFile)) {
                ZipArchiveEntry entry;
                while ((entry = input.getNextEntry()) != null) {
                    if (removedEntries.contains(entry.getName())) {
                        input.transferTo(OutputStream.nullOutputStream());
                        continue;
                    }
                    output.putArchiveEntry(new ZipArchiveEntry(entry));
                    input.transferTo(output);
                    output.closeArchiveEntry();
                }
            }
            moveAtomically(temporary, target, true);
        } finally {
            deleteTemporary(temporary);
        }
    }

    private static void copyChecked(Path source, Path target, boolean replace, PathValidator validator)
            throws IOException {
        Files.createDirectories(target.getParent());
        Path temporary = null;
        try {
            temporary = Files.createTempFile(target.getParent(), target.getFileName() + ".tmp-", "");
            Files.copy(source, temporary, StandardCopyOption.REPLACE_EXISTING);
            if (Files.mismatch(source, temporary) != -1L) {
                throw new IOException("Copied file differs from source: " + target);
            }
            validator.validate(temporary);
            moveAtomically(temporary, target, replace);
        } finally {
            deleteTemporary(temporary);
        }
    }

    private static void ensureTargetCapacity(StorageService storage, Path target, long sourceSize) {
        long existingSize;
        try {
            existingSize = Files.exists(target, LinkOption.NOFOLLOW_LINKS) ? Files.size(target) : 0L;
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot size repair target " + target, e);
        }
        long additional = Math.max(0L, sourceSize - existingSize);
        if (storage.remainingCapacity() < additional) {
            throw new IllegalStateException("Storage " + storage.getStorage().getName()
                    + " does not have enough capacity for repair");
        }
    }

    private static void moveAtomically(Path source, Path target, boolean replace) throws IOException {
        try {
            if (replace) {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
            }
        } catch (AtomicMoveNotSupportedException e) {
            log.warn("ATOMIC_MOVE is not supported for maintenance move {} -> {}; using fallback", source, target);
            if (replace) {
                Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.move(source, target);
            }
        }
    }

    private static void deleteTemporary(Path temporary) throws IOException {
        if (temporary != null) {
            Files.deleteIfExists(temporary);
        }
    }

    private Path path(UUID archiveId, String storageName, String filePath) {
        return storageRegistry.storage(archiveId, storageName).file(filePath).toPath().toAbsolutePath().normalize();
    }

    private ConfigArchive archive(UUID archiveId) {
        if (archiveId == null) {
            log.warn("Maintenance requested with null archive id");
            throw new IllegalArgumentException("Archive id cannot be null");
        }
        return archiveConfig.getArchives().stream()
                .filter(archive -> archive.getId().equals(archiveId))
                .findFirst()
                .orElseThrow(() -> {
                    log.warn("Maintenance requested for unconfigured archive {}", archiveId);
                    return new IllegalArgumentException("Archive is not configured: " + archiveId);
                });
    }

    private static ManagedName managedName(String fileName) {
        Matcher matcher = MANAGED_NAME.matcher(fileName);
        if (!matcher.matches()) {
            return null;
        }
        String hex = matcher.group(1);
        UUID id = UUID.fromString(hex.replaceFirst("(.{8})(.{4})(.{4})(.{4})(.{12})", "$1-$2-$3-$4-$5"));
        return new ManagedName(id, matcher.group(3) != null);
    }

    private MediaLocationEntity copyMediaLocation(MediaLocationEntity source, String storageName) {
        MediaLocationEntity target = new MediaLocationEntity();
        target.setId(new LocationId(source.getId().getObjectId(), storageName));
        target.setArchiveId(source.getArchiveId());
        target.setFilePath(source.getFilePath());
        target.setState(LocationState.AVAILABLE);
        target.setLastCheckedAt(LocalDateTime.now(clock));
        return target;
    }

    private BucketLocationEntity copyBucketLocation(BucketLocationEntity source, String storageName) {
        BucketLocationEntity target = new BucketLocationEntity();
        target.setId(new LocationId(source.getId().getObjectId(), storageName));
        target.setArchiveId(source.getArchiveId());
        target.setFilePath(source.getFilePath());
        target.setState(LocationState.AVAILABLE);
        target.setLastCheckedAt(LocalDateTime.now(clock));
        return target;
    }

    @FunctionalInterface
    private interface PathValidator {
        void validate(Path path) throws IOException;
    }

    private record ManagedName(UUID id, boolean temporary) {
    }

    private record MoveOutcome(boolean moved, boolean stopSource) {
    }

    private static final class ReportBuilder {
        private int scanned;
        private int updated;
        private int deleted;
        private int repaired;
        private int skipped;
        private final List<MaintenanceError> errors = new ArrayList<>();

        private void error(UUID objectId, String storageName, Throwable failure) {
            log.warn("Maintenance item error: objectId={}, storageName={}", objectId, storageName, failure);
            errors.add(new MaintenanceError(objectId, storageName, message(failure)));
        }

        private void error(UUID objectId, String storageName, String message) {
            log.warn("Maintenance item error: objectId={}, storageName={}, message={}", objectId, storageName, message);
            errors.add(new MaintenanceError(objectId, storageName, message));
        }

        private MaintenanceReport build() {
            return new MaintenanceReport(scanned, updated, deleted, repaired, skipped, errors);
        }

        private static String message(Throwable failure) {
            String message = failure.getMessage();
            return message == null || message.isBlank() ? failure.getClass().getName() : message;
        }
    }
}
