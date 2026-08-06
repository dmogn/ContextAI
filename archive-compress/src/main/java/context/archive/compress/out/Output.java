package context.archive.compress.out;

import java.io.Closeable;
import java.io.IOException;

public interface Output extends Closeable {
    void writeNext(byte[] bytes, String filename) throws IOException;
}
