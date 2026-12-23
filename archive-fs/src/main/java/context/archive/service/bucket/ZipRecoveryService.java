package context.archive.service.bucket;

import context.archive.config.ArchiveConfig;
import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.BucketState;
import context.archive.model.LocationId;
import context.archive.model.LocationState;
import context.archive.model.MediaEntity;
import context.archive.repository.BucketLocationRepository;
import context.archive.repository.BucketRepository;
import context.archive.repository.MediaRepository;
import context.archive.service.ArchiveLockManager;
import context.archive.service.io.Checksums;
import context.archive.service.io.FilePathStrategy;
import context.archive.service.io.StorageRegistry;
import context.archive.service.io.StorageService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.apache.commons.compress.archivers.zip.ZipArchiveInputStream;
import org.apache.commons.compress.archivers.zip.ZipArchiveOutputStream;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
@RequiredArgsConstructor
@Slf4j
public class ZipRecoveryService implements SmartInitializingSingleton {

    private final ArchiveConfig archiveConfig;
    private final BucketRepository bucketRepository;
    private final BucketLocationRepository bucketLocationRepository;
    private final MediaRepository mediaRepository;
    private final StorageRegistry storageRegistry;
    private final ActiveBucketManager activeBucketManager;
    private final ArchiveLockManager archiveLockManager;
    private final Clock clock;

    @Override
    public void afterSingletonsInstantiated() {
        log.info("Starting archive recovery before application traffic is enabled");
        recoverActiveBuckets();
        log.info("Archive recovery phase completed");
    }

    public void recoverActiveBuckets() {
        List<BucketEntity> activeBuckets = bucketRepository.findByState(BucketState.ACTIVE);
        log.info("Found {} unmanaged candidate bucket(s) in ACTIVE state for recovery scan", activeBuckets.size());
        int recovered = 0;
        for (BucketEntity bucket : activeBuckets) {
            try {
                archiveLockManager.withArchiveLock(bucket.getArchiveId(), () -> {
                    if (!activeBucketManager.hasOpenStreams(bucket.getId())) {
                        recoverBucket(bucket);
                    } else {
                        log.debug("Skipping bucket {} because open streams are managed by ActiveBucketManager", bucket.getId());
                    }
                    return null;
                });
                recovered++;
            } catch (RuntimeException e) {
                log.error("Recovery failed for bucket {} on archive {}", bucket.getId(), bucket.getArchiveId(), e);
                throw e;
            }
        }
        log.info("Recovery scan processed {} ACTIVE bucket(s)", recovered);
    }

    Path recover(Path archive) {
        Path target = archive.toAbsolutePath().normalize();
        Path temporary = null;
        long entries = 0;
        log.info("Recovering ZIP structure from {}", target);
        try {
            temporary = Files.createTempFile(target.getParent(), target.getFileName() + ".recovery-", ".tmp");
            boolean sawLocalHeader = false;
            try (InputStream file = Files.newInputStream(target);
                 ZipArchiveInputStream input = new ZipArchiveInputStream(file);
                 OutputStream temporaryFile = Files.newOutputStream(temporary);
                 ZipArchiveOutputStream output = new ZipArchiveOutputStream(temporaryFile)) {
                while (true) {
                    ZipArchiveEntry entry;
                    try {
                        entry = input.getNextEntry();
                    } catch (IOException e) {
                        if (!sawLocalHeader) {
                            throw e;
                        }
                        log.warn("Truncated ZIP tail after local header in {}; stopping at last complete entry", target, e);
                        break;
                    }
                    if (entry == null) {
                        break;
                    }
                    sawLocalHeader = true;
                    ByteArrayOutputStream content = new ByteArrayOutputStream();
                    try {
                        input.transferTo(content);
                    } catch (IOException e) {
                        log.warn("Incomplete last ZIP entry {} in {}; dropping incomplete tail", entry.getName(), target);
                        break;
                    }
                    output.putArchiveEntry(new ZipArchiveEntry(entry));
                    content.writeTo(output);
                    output.closeArchiveEntry();
                    entries++;
                }
            }
            moveAtomically(temporary, target);
            log.info("ZIP recovery completed for {}: {} local entries retained", target, entries);
            return archive;
        } catch (IOException e) {
            log.error("Cannot recover ZIP {}", target, e);
            throw new UncheckedIOException("Cannot recover ZIP " + target, e);
        } finally {
            deleteTemporary(temporary);
        }
    }

    private void recoverBucket(BucketEntity bucket) {
        UUID bucketId = bucket.getId();
        log.info("Recovering ACTIVE bucket {} for archive {}", bucketId, bucket.getArchiveId());
        Map<String, MediaEntity> expectedMedia = mediaRepository.findByBucketIdOrderById(bucketId).stream()
                .collect(Collectors.toMap(media -> FilePathStrategy.entryName(media.getId()), Function.identity()));
        List<BucketLocationEntity> locations = bucketLocationRepository.findByIdObjectIdOrderByIdStorageNameAsc(bucketId);
        Map<LocationId, RecoveredReplica> replicas = new LinkedHashMap<>();
        List<RuntimeException> failures = new ArrayList<>();
        RecoveredReplica source = null;

        for (BucketLocationEntity location : locations) {
            RecoveredReplica replica = new RecoveredReplica(location);
            replicas.put(location.getId(), replica);
            try {
                StorageService storage = storageRegistry.storage(bucket.getArchiveId(), storageName(location));
                replica.path = storage.file(location.getFilePath()).toPath();
                if (!Files.exists(replica.path)) {
                    replica.missing = true;
                    location.setState(LocationState.MISSING);
                    location.setLastCheckedAt(LocalDateTime.now(clock));
                    log.warn("Recovery file is missing for bucket {} on storage {}", bucketId, storageName(location));
                    continue;
                }
                recover(replica.path);
                replica.recovered = true;
                location.setPhysicalEntryCount(countEntries(replica.path));
                validate(replica.path, expectedMedia);
                replica.valid = true;
                if (source == null) {
                    source = replica;
                }
            } catch (RuntimeException | IOException e) {
                failures.add(asRuntimeException(e));
                log.warn("Cannot recover replica for bucket {} on storage {}", bucketId, storageName(location), e);
            }
        }

        if (source == null) {
            LocalDateTime checkedAt = LocalDateTime.now(clock);
            for (RecoveredReplica replica : replicas.values()) {
                if (!replica.missing) {
                    replica.location.setState(LocationState.CORRUPT);
                }
                replica.location.setLastCheckedAt(checkedAt);
            }
            bucketLocationRepository.saveAll(replicas.values().stream().map(replica -> replica.location).toList());
            String storages = locations.stream().map(this::storageName).collect(Collectors.joining(", "));
            IllegalStateException failure = new IllegalStateException(
                    "Cannot recover any valid replica for bucket " + bucketId + "; storages: " + storages);
            failures.forEach(failure::addSuppressed);
            log.error("Cannot recover any valid replica for bucket {}", bucketId, failure);
            throw failure;
        }

        LocalDateTime checkedAt = LocalDateTime.now(clock);
        for (RecoveredReplica replica : replicas.values()) {
            if (replica.valid) {
                replica.location.setState(LocationState.AVAILABLE);
                replica.location.setLastCheckedAt(checkedAt);
            }
        }
        for (BucketLocationEntity location : locations) {
            RecoveredReplica replica = replicas.get(location.getId());
            if (replica != null && replica.valid) {
                continue;
            }
            if (replica != null && replica.missing) {
                location.setState(LocationState.MISSING);
                location.setLastCheckedAt(checkedAt);
                continue;
            }
            try {
                StorageService targetStorage = storageRegistry.storage(bucket.getArchiveId(), storageName(location));
                Path target = targetStorage.file(location.getFilePath()).toPath();
                if (replica != null && replica.recovered) {
                    rewriteValidArchives(target, List.of(source.path, target));
                } else {
                    rewriteValidArchives(target, List.of(source.path));
                }
                location.setPhysicalEntryCount(countEntries(target));
                location.setState(LocationState.AVAILABLE);
                log.info("Repaired ZIP replica of bucket {} on storage {}", bucketId, storageName(location));
            } catch (RuntimeException | IOException e) {
                location.setState(LocationState.CORRUPT);
                log.warn("Cannot repair bucket {} replica on storage {}", bucketId, storageName(location), e);
            }
            location.setLastCheckedAt(checkedAt);
        }
        bucketLocationRepository.saveAll(locations);
        bucket.setState(BucketState.SEALED);
        bucket.setSealedAt(checkedAt);
        bucketRepository.save(bucket);
        log.info("Recovery sealed bucket {} with source on storage {}", bucketId, storageName(source.location));
    }

    private long countEntries(Path archive) throws IOException {
        long count = 0;
        try (InputStream file = Files.newInputStream(archive);
             ZipArchiveInputStream input = new ZipArchiveInputStream(file)) {
            while (input.getNextEntry() != null) {
                count = Math.incrementExact(count);
                input.transferTo(OutputStream.nullOutputStream());
            }
        }
        return count;
    }

    private void validate(Path archive, Map<String, MediaEntity> expectedMedia) throws IOException {
        Set<String> found = new HashSet<>();
        try (InputStream file = Files.newInputStream(archive);
             ZipArchiveInputStream input = new ZipArchiveInputStream(file)) {
            ZipArchiveEntry entry;
            while ((entry = input.getNextEntry()) != null) {
                MediaEntity media = expectedMedia.get(entry.getName());
                if (media == null) {
                    input.transferTo(OutputStream.nullOutputStream());
                    continue;
                }
                byte[] content = input.readAllBytes();
                if (!found.add(entry.getName())) {
                    log.warn("Duplicate media entry {} detected in {}", entry.getName(), archive);
                    throw new IOException("Duplicate media entry " + entry.getName() + " in " + archive);
                }
                if (archiveConfig.isVerifyChecksum() && !Checksums.matches(content, media.getChecksum())) {
                    log.warn("Checksum mismatch for media {} in {}", media.getId(), archive);
                    throw new IOException("Checksum mismatch for media " + media.getId() + " in " + archive);
                }
            }
        }
        if (!found.equals(expectedMedia.keySet())) {
            Set<String> missing = new HashSet<>(expectedMedia.keySet());
            missing.removeAll(found);
            log.warn("Recovered ZIP {} is missing media entries {}", archive, missing);
            throw new IOException("ZIP " + archive + " is missing media entries " + missing);
        }
    }

    private void rewriteValidArchives(Path target, List<Path> sources) {
        Path normalizedTarget = target.toAbsolutePath().normalize();
        Path temporary = null;
        log.info("Rebuilding ZIP {} from {} source(s)", normalizedTarget, sources.size());
        try {
            Files.createDirectories(normalizedTarget.getParent());
            temporary = Files.createTempFile(normalizedTarget.getParent(),
                    normalizedTarget.getFileName() + ".recovery-", ".tmp");
            try (OutputStream file = Files.newOutputStream(temporary);
                 ZipArchiveOutputStream output = new ZipArchiveOutputStream(file)) {
                Set<String> names = new HashSet<>();
                for (Path source : sources) {
                    appendEntries(source, output, names);
                }
            }
            moveAtomically(temporary, normalizedTarget);
        } catch (IOException e) {
            log.error("Cannot rebuild ZIP {}", normalizedTarget, e);
            throw new UncheckedIOException("Cannot rebuild ZIP " + normalizedTarget, e);
        } finally {
            deleteTemporary(temporary);
        }
    }

    private void appendEntries(Path source, ZipArchiveOutputStream output, Set<String> names) throws IOException {
        try (InputStream file = Files.newInputStream(source);
             ZipArchiveInputStream input = new ZipArchiveInputStream(file)) {
            ZipArchiveEntry entry;
            while ((entry = input.getNextEntry()) != null) {
                if (!names.add(entry.getName())) {
                    input.transferTo(OutputStream.nullOutputStream());
                    continue;
                }
                output.putArchiveEntry(new ZipArchiveEntry(entry));
                input.transferTo(output);
                output.closeArchiveEntry();
            }
        }
    }

    private String storageName(BucketLocationEntity location) {
        return location.getId().getStorageName();
    }

    private static RuntimeException asRuntimeException(Exception failure) {
        return failure instanceof RuntimeException runtimeException
                ? runtimeException : new UncheckedIOException((IOException) failure);
    }

    private static void moveAtomically(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            log.warn("ATOMIC_MOVE is not supported during recovery from {} to {}; using fallback", source, target);
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static void deleteTemporary(Path temporary) {
        if (temporary == null) {
            return;
        }
        try {
            Files.deleteIfExists(temporary);
        } catch (IOException e) {
            log.warn("Cannot delete recovery temporary file {}", temporary, e);
        }
    }

    private static final class RecoveredReplica {

        private final BucketLocationEntity location;
        private Path path;
        private boolean recovered;
        private boolean valid;
        private boolean missing;

        private RecoveredReplica(BucketLocationEntity location) {
            this.location = location;
        }
    }
}
