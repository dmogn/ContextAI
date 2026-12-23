package context.archive.service.bucket;

import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.BucketState;
import context.archive.model.LocationId;
import context.archive.model.LocationState;
import context.archive.model.MediaEntity;
import context.archive.service.io.FilePathStrategy;
import context.archive.service.io.StorageService;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.apache.commons.compress.archivers.zip.ZipArchiveOutputStream;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.zip.ZipFile;

@Slf4j
final class ActiveBucket {

    private final BucketEntity bucket;
    private final Clock clock;
    private final LocalDateTime createdAt;
    private final Map<String, ZipArchiveOutputStream> streams = new LinkedHashMap<>();
    private final Map<String, OutputStream> outputs = new LinkedHashMap<>();
    private final Map<String, StorageService> storages = new LinkedHashMap<>();
    private final Map<String, BucketLocationEntity> locations = new LinkedHashMap<>();
    private final Map<String, Long> physicalEntryCounts = new LinkedHashMap<>();
    private final Set<String> writableReplicas = new HashSet<>();
    private final Set<String> closeFailedReplicas = new HashSet<>();
    private LocalDateTime lastWriteAt;
    private boolean closeSucceeded;

    ActiveBucket(BucketEntity bucket, List<StorageService> selectedStorages, int pathDepth, Clock clock) {
        this.bucket = bucket;
        this.clock = clock;
        this.createdAt = bucket.getCreatedAt();
        this.lastWriteAt = bucket.getLastWriteAt();
        List<IOException> failures = new ArrayList<>();
        log.info("Opening ZIP bucket {} on {} selected storage(s)", bucket.getId(), selectedStorages.size());
        for (StorageService storage : selectedStorages) {
            String storageName = storage.getStorage().getName();
            BucketLocationEntity location = location(bucket, storageName, pathDepth);
            locations.put(storageName, location);
            physicalEntryCounts.put(storageName, location.getPhysicalEntryCount());
            try {
                OutputStream output = storage.openArchiveOutputStream(bucket.getId());
                outputs.put(storageName, output);
                streams.put(storageName, new ZipArchiveOutputStream(output));
                storages.put(storageName, storage);
                writableReplicas.add(storageName);
                location.setState(LocationState.AVAILABLE);
            } catch (RuntimeException e) {
                location.setState(LocationState.MISSING);
                failures.add(asIOException(e));
                log.warn("Cannot open ZIP replica for bucket {} on storage {}", bucket.getId(), storageName, e);
            }
        }
        if (streams.isEmpty()) {
            log.error("Cannot open any ZIP replica for bucket {}", bucket.getId());
            throw failure("Cannot open any ZIP replica for bucket " + bucket.getId(), failures);
        }
        log.info("ZIP bucket {} is open with {} writable replica(s)", bucket.getId(), writableReplicas.size());
    }

    synchronized void append(MediaEntity media, byte[] bytes) {
        List<IOException> failures = new ArrayList<>();
        int appended = 0;
        for (String storageName : new ArrayList<>(writableReplicas)) {
            ZipArchiveOutputStream stream = streams.get(storageName);
            try {
                long physicalEntries = Math.incrementExact(physicalEntryCounts.get(storageName));
                physicalEntryCounts.put(storageName, physicalEntries);
                locations.get(storageName).setPhysicalEntryCount(physicalEntries);
                stream.putArchiveEntry(new ZipArchiveEntry(FilePathStrategy.entryName(media.getId())));
                stream.write(bytes);
                stream.closeArchiveEntry();
                stream.flush();
                StorageService storage = storages.get(storageName);
                long centralDirectoryOffset = storage.size(locations.get(storageName).getFilePath());
                if (storage.remainingCapacity() < ZipCapacity.finalizationOverhead(
                        physicalEntryCounts.get(storageName), centralDirectoryOffset)) {
                    throw new IOException("ZIP finalization overhead exceeds remaining capacity on " + storageName);
                }
                appended++;
                log.trace("Appended Media {} to bucket {} on storage {}, physical entries={}",
                        media.getId(), bucket.getId(), storageName, physicalEntries);
            } catch (IOException | RuntimeException e) {
                IOException failure = asIOException(e);
                failures.add(failure);
                log.warn("Append failed for Media {} in bucket {} on storage {}; degrading replica",
                        media.getId(), bucket.getId(), storageName, e);
                failReplica(storageName, failure);
            }
        }
        if (appended == 0) {
            log.error("Cannot append Media {} to any ZIP replica of bucket {}", media.getId(), bucket.getId());
            throw failure("Cannot append any ZIP replica for bucket " + bucket.getId(), failures);
        }
        bucket.setMediaCount(bucket.getMediaCount() + 1);
        bucket.setSize(bucket.getSize() + bytes.length);
        lastWriteAt = LocalDateTime.now(clock);
        bucket.setLastWriteAt(lastWriteAt);
    }

    synchronized boolean hasCapacity(long bytes) {
        for (String storageName : new ArrayList<>(writableReplicas)) {
            try {
                StorageService storage = storages.get(storageName);
                long currentOffset = storage.size(locations.get(storageName).getFilePath());
                long reservation = ZipCapacity.admissionReservation(
                        physicalEntryCounts.get(storageName), currentOffset, bytes);
                long remaining = storage.remainingCapacity();
                if (remaining < reservation) {
                    log.debug("Bucket {} has insufficient capacity on storage {}: remaining={}, reservation={}",
                            bucket.getId(), storageName, remaining, reservation);
                    return false;
                }
            } catch (RuntimeException e) {
                log.warn("Capacity probe failed for bucket {} on storage {}; degrading replica",
                        bucket.getId(), storageName, e);
                failReplica(storageName, asIOException(e));
            }
        }
        if (writableReplicas.isEmpty()) {
            log.error("No writable ZIP replicas remain for bucket {}", bucket.getId());
            throw new UncheckedIOException("No writable ZIP replicas for bucket " + bucket.getId(),
                    new IOException("All replica capacity checks failed"));
        }
        return true;
    }

    synchronized void close() {
        if (bucket.getState() == BucketState.SEALED) {
            log.trace("ZIP bucket {} is already sealed; no streams require close", bucket.getId());
            return;
        }
        log.info("Closing ZIP bucket {}", bucket.getId());
        if (!closeSucceeded) {
            List<IOException> failures = closeOwnedReplicas();
            if (!closeSucceeded) {
                bucket.setState(BucketState.ACTIVE);
                bucket.setSealedAt(null);
                log.error("Cannot close any ZIP replica for bucket {}", bucket.getId());
                throw failure("Cannot close any ZIP replica for bucket " + bucket.getId(), failures);
            }
        }
        bucket.setState(BucketState.SEALED);
        bucket.setSealedAt(LocalDateTime.now(clock));
        log.info("ZIP bucket {} sealed with mediaCount={}, size={}", bucket.getId(), bucket.getMediaCount(), bucket.getSize());
    }

    synchronized void closeRemaining() {
        if (streams.isEmpty()) {
            log.trace("No remaining open streams for bucket {}", bucket.getId());
            return;
        }
        log.info("Closing remaining replicas of bucket {}", bucket.getId());
        List<IOException> failures = closeOwnedReplicas();
        if (!failures.isEmpty()) {
            log.error("Cannot close remaining replicas for bucket {}", bucket.getId());
            throw failure("Cannot close remaining ZIP replicas for bucket " + bucket.getId(), failures);
        }
    }

    synchronized boolean hasOpenStreams() {
        return !streams.isEmpty();
    }

    synchronized boolean hasSealedReplica() {
        return closeSucceeded;
    }

    private List<IOException> closeOwnedReplicas() {
        List<IOException> failures = new ArrayList<>();
        for (String storageName : new ArrayList<>(streams.keySet())) {
            try {
                boolean available = true;
                if (closeFailedReplicas.contains(storageName)) {
                    log.debug("Retrying raw output stream close for bucket {} on storage {}", bucket.getId(), storageName);
                    outputs.get(storageName).close();
                    if (Files.exists(storages.get(storageName).getRoot()
                            .resolve(locations.get(storageName).getFilePath()))) {
                        verifyReadableZip(storageName);
                    } else {
                        available = false;
                    }
                } else {
                    try {
                        streams.get(storageName).close();
                    } catch (IOException | RuntimeException e) {
                        closeFailedReplicas.add(storageName);
                        throw e;
                    }
                }
                verifyActualCapacity(storages.get(storageName));
                streams.remove(storageName);
                outputs.remove(storageName);
                storages.remove(storageName);
                closeFailedReplicas.remove(storageName);
                writableReplicas.remove(storageName);
                if (available) {
                    locations.get(storageName).setState(LocationState.AVAILABLE);
                }
                locations.get(storageName).setLastCheckedAt(LocalDateTime.now(clock));
                closeSucceeded = true;
                log.info("Closed and released ZIP replica of bucket {} on storage {}", bucket.getId(), storageName);
            } catch (IOException | RuntimeException e) {
                failures.add(asIOException(e));
                writableReplicas.remove(storageName);
                locations.get(storageName).setState(LocationState.MISSING);
                locations.get(storageName).setLastCheckedAt(LocalDateTime.now(clock));
                log.warn("Cannot close ZIP replica of bucket {} on storage {}; stream retained for retry",
                        bucket.getId(), storageName, e);
            }
        }
        return failures;
    }

    synchronized void restore(long mediaCount, long size, LocalDateTime lastWriteAt,
                              BucketState state, LocalDateTime sealedAt) {
        bucket.setMediaCount(mediaCount);
        bucket.setSize(size);
        this.lastWriteAt = lastWriteAt;
        bucket.setLastWriteAt(lastWriteAt);
        bucket.setState(state);
        bucket.setSealedAt(sealedAt);
    }

    BucketEntity getBucket() {
        return bucket;
    }

    LocalDateTime getCreatedAt() {
        return createdAt;
    }

    LocalDateTime getLastWriteAt() {
        return lastWriteAt;
    }

    Collection<BucketLocationEntity> getLocations() {
        return locations.values();
    }

    private void failReplica(String storageName, IOException failure) {
        log.warn("Removing writable replica of bucket {} on storage {} from active append set", bucket.getId(), storageName);
        writableReplicas.remove(storageName);
        ZipArchiveOutputStream stream = streams.get(storageName);
        if (stream != null) {
            try {
                stream.close();
                streams.remove(storageName);
                outputs.remove(storageName);
                storages.remove(storageName);
            } catch (IOException | RuntimeException closeFailure) {
                closeFailedReplicas.add(storageName);
                failure.addSuppressed(closeFailure);
                log.warn("Cannot close failed replica stream for bucket {} on storage {}; retaining for cleanup",
                        bucket.getId(), storageName, closeFailure);
            }
        }
        BucketLocationEntity location = locations.get(storageName);
        location.setState(LocationState.MISSING);
        location.setLastCheckedAt(LocalDateTime.now(clock));
    }

    private void verifyReadableZip(String storageName) throws IOException {
        String filePath = locations.get(storageName).getFilePath();
        try (ZipFile ignored = new ZipFile(storages.get(storageName).file(filePath))) {
            log.trace("Verified readable ZIP for bucket {} on storage {}", bucket.getId(), storageName);
        }
    }

    private void verifyActualCapacity(StorageService storage) throws IOException {
        Long maxSize = storage.getStorage().getMaxSize();
        if (maxSize != null && storage.usedBytes() > maxSize) {
            throw new IOException("Closed ZIP exceeds max-size on storage " + storage.getStorage().getName());
        }
    }

    private BucketLocationEntity location(BucketEntity bucket, String storageName, int pathDepth) {
        BucketLocationEntity location = new BucketLocationEntity();
        location.setId(new LocationId(bucket.getId(), storageName));
        location.setArchiveId(bucket.getArchiveId());
        location.setFilePath(FilePathStrategy.archiveFilePath(bucket.getId(), pathDepth));
        location.setState(LocationState.MISSING);
        location.setLastCheckedAt(LocalDateTime.now(clock));
        return location;
    }

    private static UncheckedIOException failure(String message, List<IOException> failures) {
        IOException cause = failures.isEmpty() ? new IOException(message) : failures.get(0);
        UncheckedIOException failure = new UncheckedIOException(message, cause);
        failures.stream().skip(1).forEach(failure::addSuppressed);
        return failure;
    }

    private static IOException asIOException(Exception failure) {
        if (failure instanceof UncheckedIOException unchecked) {
            return unchecked.getCause();
        }
        return failure instanceof IOException ioException ? ioException : new IOException(failure);
    }
}
