package context.archive.service;

import context.archive.model.Bucket;
import context.archive.model.Media;
import context.archive.repository.MediaRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.data.util.Pair;

import java.io.Closeable;
import java.io.IOException;
import java.util.Iterator;

/**
 * Low-level natural order iterator for fast iteration.
 */
@RequiredArgsConstructor
class FSBucketNOIterator implements Iterator<Pair<Media, byte[]>>, Closeable {

    private final Bucket bucket;
    private final MediaRepository mediaRepository;

    @Override
    public boolean hasNext() {
        throw new IllegalStateException("Not yet implemented");
    }

    @Override
    public Pair<Media, byte[]> next() {
        throw new IllegalStateException("Not yet implemented");
    }

    @Override
    public void close() throws IOException {
        throw new IllegalStateException("Not yet implemented");
    }
}
