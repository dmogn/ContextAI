package context.archive.service.bucket;

import context.archive.model.BucketEntity;
import context.archive.model.BucketLocationEntity;
import context.archive.model.BucketState;
import context.archive.model.LocationId;
import context.archive.model.LocationState;
import context.archive.model.MediaEntity;
import context.archive.service.io.FilePathStrategy;
import context.archive.service.io.StorageService;
import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.apache.commons.compress.archivers.zip.ZipArchiveOutputStream;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

final class ActiveBucket {

    private final BucketEntity bucket;
    private final Clock clock;
    private final LocalDateTime createdAt;
    private final Map<String, ZipArchiveOutputStream> streams = new LinkedHashMap<>();
    private final Map<String, StorageService> storages = new LinkedHashMap<>();
    private final Map<String, BucketLocationEntity> locations = new LinkedHashMap<>();
    private LocalDateTime lastWriteAt;
    private boolean closeSucceeded;

    ActiveBucket(BucketEntity bucket, List<StorageService> selectedStorages, int pathDepth, Clock clock) {
        this.bucket = bucket;
        this.clock = clock;
        this.createdAt = bucket.getCreatedAt();
        this.lastWriteAt = bucket.getLastWriteAt();
        List<IOException> failures = new ArrayList<>();
        for (StorageService storage : selectedStorages) {
            String storageName = storage.getStorage().getName();
            BucketLocationEntity location = location(bucket, storageName, pathDepth);
            locations.put(storageName, location);
            try {
                OutputStream output = storage.openArchiveOutputStream(bucket.getId());
                streams.put(storageName, new ZipArchiveOutputStream(output));
                storages.put(storageName, storage);
                location.setState(LocationState.AVAILABLE);
            } catch (RuntimeException e) {
                location.setState(LocationState.MISSING);
                failures.add(asIOException(e));
            }
        }
        if (streams.isEmpty()) {
            throw failure("Cannot open any ZIP replica for bucket " + bucket.getId(), failures);
        }
    }

    synchronized void append(MediaEntity media, byte[] bytes) {
        List<IOException> failures = new ArrayList<>();
        int appended = 0;
        for (String storageName : new ArrayList<>(streams.keySet())) {
            ZipArchiveOutputStream stream = streams.get(storageName);
            try {
                stream.putArchiveEntry(new ZipArchiveEntry(FilePathStrategy.entryName(media.getId())));
                stream.write(bytes);
                stream.closeArchiveEntry();
                stream.flush();
                StorageService storage = storages.get(storageName);
                long centralDirectoryOffset = storage.size(locations.get(storageName).getFilePath());
                if (storage.remainingCapacity() < ZipCapacity.finalizationOverhead(
                        bucket.getMediaCount() + 1, centralDirectoryOffset)) {
                    throw new IOException("ZIP finalization overhead exceeds remaining capacity on " + storageName);
                }
                appended++;
            } catch (IOException | RuntimeException e) {
                IOException failure = asIOException(e);
                failures.add(failure);
                failReplica(storageName, failure);
            }
        }
        if (appended == 0) {
            throw failure("Cannot append any ZIP replica for bucket " + bucket.getId(), failures);
        }
        bucket.setMediaCount(bucket.getMediaCount() + 1);
        bucket.setSize(bucket.getSize() + bytes.length);
        lastWriteAt = LocalDateTime.now(clock);
        bucket.setLastWriteAt(lastWriteAt);
    }

    synchronized boolean hasCapacity(long bytes) {
        for (String storageName : new ArrayList<>(streams.keySet())) {
            try {
                StorageService storage = storages.get(storageName);
                long currentOffset = storage.size(locations.get(storageName).getFilePath());
                long reservation = ZipCapacity.admissionReservation(
                        bucket.getMediaCount(), currentOffset, bytes);
                if (storage.remainingCapacity() < reservation) {
                    return false;
                }
            } catch (RuntimeException e) {
                failReplica(storageName, asIOException(e));
            }
        }
        if (streams.isEmpty()) {
            throw new UncheckedIOException("No writable ZIP replicas for bucket " + bucket.getId(),
                    new IOException("All replica capacity checks failed"));
        }
        return true;
    }

    synchronized void close() {
        if (bucket.getState() == BucketState.SEALED) {
            return;
        }
        if (!closeSucceeded) {
            List<IOException> failures = new ArrayList<>();
            int closed = 0;
            for (String storageName : new ArrayList<>(streams.keySet())) {
                try {
                    streams.get(storageName).close();
                    verifyActualCapacity(storages.get(storageName));
                    streams.remove(storageName);
                    storages.remove(storageName);
                    locations.get(storageName).setState(LocationState.AVAILABLE);
                    locations.get(storageName).setLastCheckedAt(LocalDateTime.now(clock));
                    closed++;
                } catch (IOException | RuntimeException e) {
                    failures.add(asIOException(e));
                    locations.get(storageName).setState(LocationState.MISSING);
                    locations.get(storageName).setLastCheckedAt(LocalDateTime.now(clock));
                }
            }
            if (closed == 0) {
                bucket.setState(BucketState.ACTIVE);
                bucket.setSealedAt(null);
                throw failure("Cannot close any ZIP replica for bucket " + bucket.getId(), failures);
            }
            streams.clear();
            storages.clear();
            closeSucceeded = true;
        }
        bucket.setState(BucketState.SEALED);
        bucket.setSealedAt(LocalDateTime.now(clock));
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
        ZipArchiveOutputStream stream = streams.remove(storageName);
        storages.remove(storageName);
        if (stream != null) {
            try {
                stream.close();
            } catch (IOException | RuntimeException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
        }
        BucketLocationEntity location = locations.get(storageName);
        location.setState(LocationState.MISSING);
        location.setLastCheckedAt(LocalDateTime.now(clock));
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
