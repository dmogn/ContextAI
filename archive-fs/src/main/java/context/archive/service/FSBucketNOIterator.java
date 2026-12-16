package context.archive.service;

import context.archive.compress.in.InputNaturalOrderIterator;
import context.archive.model.Bucket;
import context.archive.model.Media;
import context.archive.model.MediaEntity;
import context.archive.repository.MediaRepository;
import context.archive.service.io.FilePathStrategy;
import org.springframework.data.util.Pair;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;

/**
 * Low-level natural order iterator for fast iteration.
 */
class FSBucketNOIterator implements Iterator<Pair<Media, byte[]>>, Closeable {

    private final InputNaturalOrderIterator input;
    private final Map<String, Media> mediaByEntry;
    private final UUID bucketId;
    private final ArchiveLockManager.ArchiveLockHandle archiveLock;
    private Pair<Media, byte[]> next;
    private boolean closed;

    FSBucketNOIterator(Bucket bucket, MediaRepository mediaRepository, MediaMapper mediaMapper,
                       InputNaturalOrderIterator input) {
        this(bucket, mediaRepository, mediaMapper, input, null);
    }

    FSBucketNOIterator(Bucket bucket, MediaRepository mediaRepository, MediaMapper mediaMapper,
                       InputNaturalOrderIterator input, ArchiveLockManager.ArchiveLockHandle archiveLock) {
        this.input = input;
        this.bucketId = bucket.getId();
        this.archiveLock = archiveLock;
        this.mediaByEntry = new HashMap<>();
        try {
            for (MediaEntity entity : mediaRepository.findByBucketIdOrderById(bucket.getId())) {
                Media media = mediaMapper.toMedia(entity);
                mediaByEntry.put(FilePathStrategy.entryName(entity.getId()), media);
            }
        } catch (RuntimeException | Error e) {
            try {
                input.close();
            } catch (IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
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
        try {
            Optional<Pair<String, byte[]>> entry = input.next();
            if (entry.isEmpty()) {
                close();
                return false;
            }
            Media media = mediaByEntry.get(entry.get().getFirst());
            if (media == null) {
                throw new IOException("Unknown media ZIP entry " + entry.get().getFirst()
                        + " in bucket " + bucketId);
            }
            next = Pair.of(media, entry.get().getSecond());
            return true;
        } catch (IOException | RuntimeException e) {
            closeAfterFailure(e);
            throw e instanceof UncheckedIOException unchecked
                    ? unchecked
                    : new UncheckedIOException("Cannot iterate bucket " + bucketId, asIOException(e));
        }
    }

    @Override
    public Pair<Media, byte[]> next() {
        if (!hasNext()) {
            throw new NoSuchElementException("Bucket ZIP is exhausted");
        }
        Pair<Media, byte[]> result = next;
        next = null;
        return result;
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            next = null;
            try {
                input.close();
            } finally {
                if (archiveLock != null) {
                    archiveLock.close();
                }
            }
        }
    }

    private void closeAfterFailure(Exception failure) {
        try {
            close();
        } catch (IOException closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }

    private static IOException asIOException(Exception failure) {
        return failure instanceof IOException ioException ? ioException : new IOException(failure);
    }
}
