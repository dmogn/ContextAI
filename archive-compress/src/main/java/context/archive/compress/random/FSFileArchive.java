package context.archive.compress.random;

import java.io.Closeable;
import java.io.IOException;
import java.util.Set;

/**
 * API for work with file archive (ZIP, 7Z, RAR, etc.).
 */
public interface FSFileArchive extends Closeable {
    Set<String> getEntries();

    byte[] get(String filename) throws IOException;
}
