package context.archive.service;

import context.archive.compress.in.InputNaturalOrderIterator;
import context.archive.model.Bucket;
import context.archive.model.BucketLocationEntity;
import context.archive.model.Media;
import context.archive.model.MediaEntity;
import context.archive.repository.MediaRepository;
import context.archive.service.io.Checksums;
import context.archive.service.io.FilePathStrategy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.util.Pair;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Low-level natural order iterator for fast iteration.
 */
@Slf4j
class FSBucketNOIterator implements Iterator<Pair<Media, byte[]>>, Closeable {

    private final Map<String, Media> mediaByEntry;
    private final UUID bucketId;
    private final ArchiveLockManager.ArchiveLockHandle archiveLock;
    private final List<BucketLocationEntity> pendingLocations;
    private final Function<BucketLocationEntity, InputNaturalOrderIterator> inputFactory;
    private final Consumer<BucketLocationEntity> corruptionReporter;
    private final boolean verifyChecksum;
    private final List<IOException> failures = new ArrayList<>();
    private final List<String> returnedEntries = new ArrayList<>();
    private final Set<String> seenKnownEntries = new HashSet<>();
    private InputNaturalOrderIterator input;
    private BucketLocationEntity currentLocation;
    private Pair<Media, byte[]> next;
    private String nextEntry;
    private boolean closed;

    FSBucketNOIterator(Bucket bucket, MediaRepository mediaRepository, MediaMapper mediaMapper,
                       InputNaturalOrderIterator input) {
        this(bucket, mediaRepository, mediaMapper, input, null);
    }

    FSBucketNOIterator(Bucket bucket, MediaRepository mediaRepository, MediaMapper mediaMapper,
                       InputNaturalOrderIterator input, ArchiveLockManager.ArchiveLockHandle archiveLock) {
        this(bucket, mediaRepository, mediaMapper, input, List.of(), null, null, false, archiveLock);
    }

    FSBucketNOIterator(Bucket bucket, MediaRepository mediaRepository, MediaMapper mediaMapper,
                       List<BucketLocationEntity> locations,
                       Function<BucketLocationEntity, InputNaturalOrderIterator> inputFactory,
                       Consumer<BucketLocationEntity> corruptionReporter, boolean verifyChecksum,
                       ArchiveLockManager.ArchiveLockHandle archiveLock) {
        this(bucket, mediaRepository, mediaMapper, null, locations, inputFactory, corruptionReporter,
                verifyChecksum, archiveLock);
    }

    private FSBucketNOIterator(Bucket bucket, MediaRepository mediaRepository, MediaMapper mediaMapper,
                               InputNaturalOrderIterator input, List<BucketLocationEntity> locations,
                               Function<BucketLocationEntity, InputNaturalOrderIterator> inputFactory,
                               Consumer<BucketLocationEntity> corruptionReporter, boolean verifyChecksum,
                               ArchiveLockManager.ArchiveLockHandle archiveLock) {
        this.input = input;
        this.bucketId = bucket.getId();
        this.archiveLock = archiveLock;
        this.pendingLocations = new ArrayList<>(locations);
        this.inputFactory = inputFactory;
        this.corruptionReporter = corruptionReporter;
        this.verifyChecksum = verifyChecksum;
        this.mediaByEntry = new HashMap<>();
        try {
            for (MediaEntity entity : mediaRepository.findByBucketIdOrderById(bucket.getId())) {
                Media media = mediaMapper.toMedia(entity);
                mediaByEntry.put(FilePathStrategy.entryName(entity.getId()), media);
            }
            if (inputFactory != null) {
                initializeReplica();
            }
        } catch (RuntimeException | Error e) {
            log.error("Cannot initialize bucket iterator for bucket {}", bucketId, e);
            closeAfterFailure(e);
            throw e;
        }
    }

    @Override
    public boolean hasNext() {
        if (closed) {
            return false;
        }
        if (next != null) {
            return true;
        }
        while (!closed) {
            try {
                if (input == null && !openNextReplica()) {
                    throw iterationFailure();
                }
                Optional<Pair<String, byte[]>> entry = input.next();
                if (entry.isEmpty()) {
                    if (!seenKnownEntries.equals(mediaByEntry.keySet())) {
                        Set<String> missing = new HashSet<>(mediaByEntry.keySet());
                        missing.removeAll(seenKnownEntries);
                        throw new IOException("ZIP is missing media entries " + missing
                                + " in bucket " + bucketId + replicaDescription());
                    }
                    log.debug("Bucket iterator reached complete EOF for bucket {}", bucketId);
                    close();
                    return false;
                }
                String entryName = entry.get().getFirst();
                Media media = mediaByEntry.get(entryName);
                if (media == null) {
                    log.trace("Skipping unknown ZIP entry {} in bucket {}", entryName, bucketId);
                    continue;
                }
                if (!seenKnownEntries.add(entryName)) {
                    throw new IOException("Duplicate media ZIP entry " + entryName
                            + " in bucket " + bucketId);
                }
                byte[] bytes = entry.get().getSecond();
                if (verifyChecksum && !Checksums.matches(bytes, media.getChecksum())) {
                    throw new IOException("Checksum mismatch for media " + media.getId()
                            + " in bucket " + bucketId + replicaDescription());
                }
                nextEntry = entry.get().getFirst();
                next = Pair.of(media, bytes);
                return true;
            } catch (IOException | RuntimeException e) {
                log.warn("Iterator failure in bucket {}: {}", bucketId, e.getMessage());
                if (inputFactory == null) {
                    log.error("Cannot iterate bucket {} from direct input", bucketId, e);
                    closeAfterFailure(e);
                    throw e instanceof UncheckedIOException unchecked
                            ? unchecked : new UncheckedIOException("Cannot iterate bucket " + bucketId, asIOException(e));
                }
                failures.add(asIOException(e));
                failCurrentReplica(e);
                if (pendingLocations.isEmpty()) {
                    UncheckedIOException failure = iterationFailure();
                    log.error("All ZIP replicas failed during iteration of bucket {}", bucketId, failure);
                    closeAfterFailure(failure);
                    throw failure;
                }
                log.info("Switching to another ZIP replica while iterating bucket {}", bucketId);
            }
        }
        return false;
    }

    @Override
    public Pair<Media, byte[]> next() {
        if (!hasNext()) {
            log.debug("Requesting next item from exhausted bucket iterator {}", bucketId);
            throw new NoSuchElementException("Bucket ZIP is exhausted");
        }
        Pair<Media, byte[]> result = next;
        returnedEntries.add(nextEntry);
        next = null;
        nextEntry = null;
        return result;
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            next = null;
            nextEntry = null;
            log.debug("Closing bucket iterator for {} after {} emitted Media", bucketId, returnedEntries.size());
            try {
                closeInput();
            } catch (IOException e) {
                log.error("Error closing ZIP input for bucket {}", bucketId, e);
                throw e;
            } finally {
                if (archiveLock != null) {
                    archiveLock.close();
                }
            }
        }
    }

    private void initializeReplica() {
        while (input == null && !pendingLocations.isEmpty()) {
            try {
                openNextReplica();
            } catch (IOException | RuntimeException e) {
                log.warn("Cannot initialize bucket {} on candidate replica: {}", bucketId, e.getMessage());
                failures.add(asIOException(e));
                failCurrentReplica(e);
            }
        }
        if (input == null) {
            throw iterationFailure();
        }
    }

    private boolean openNextReplica() throws IOException {
        if (pendingLocations.isEmpty()) {
            return false;
        }
        currentLocation = pendingLocations.remove(0);
        log.debug("Opening ZIP replica of bucket {} on storage {}", bucketId, currentLocation.getId().getStorageName());
        input = inputFactory.apply(currentLocation);
        for (String expectedEntry : returnedEntries) {
            Optional<Pair<String, byte[]>> entry;
            do {
                entry = input.next();
            } while (entry.isPresent() && !mediaByEntry.containsKey(entry.get().getFirst()));
            if (entry.isEmpty() || !expectedEntry.equals(entry.get().getFirst())) {
                throw new IOException("Physical ZIP order differs on replica "
                        + currentLocation.getId().getStorageName() + " for bucket " + bucketId);
            }
        }
        seenKnownEntries.clear();
        seenKnownEntries.addAll(returnedEntries);
        return true;
    }

    private void failCurrentReplica(Exception failure) {
        try {
            closeInput();
        } catch (IOException closeFailure) {
            log.warn("Error closing failed replica input for bucket {}", bucketId, closeFailure);
            failure.addSuppressed(closeFailure);
        }
        if (currentLocation != null && corruptionReporter != null) {
            try {
                corruptionReporter.accept(currentLocation);
            } catch (RuntimeException reportFailure) {
                log.error("Cannot persist CORRUPT state for bucket {} replica", bucketId, reportFailure);
                failure.addSuppressed(reportFailure);
            }
        }
        currentLocation = null;
    }

    private void closeInput() throws IOException {
        InputNaturalOrderIterator toClose = input;
        input = null;
        if (toClose != null) {
            toClose.close();
        }
    }

    private String replicaDescription() {
        return currentLocation == null ? "" : " on storage " + currentLocation.getId().getStorageName();
    }

    private UncheckedIOException iterationFailure() {
        IOException cause = failures.isEmpty()
                ? new IOException("No available ZIP replicas")
                : failures.get(0);
        UncheckedIOException failure = new UncheckedIOException("Cannot iterate bucket " + bucketId, cause);
        failures.stream().skip(1).forEach(failure::addSuppressed);
        return failure;
    }

    private void closeAfterFailure(Throwable failure) {
        try {
            close();
        } catch (IOException closeFailure) {
            log.error("Error releasing iterator resources after failure for bucket {}", bucketId, closeFailure);
            failure.addSuppressed(closeFailure);
        }
    }

    private static IOException asIOException(Exception failure) {
        if (failure instanceof UncheckedIOException unchecked) {
            return unchecked.getCause();
        }
        return failure instanceof IOException ioException ? ioException : new IOException(failure);
    }
}
