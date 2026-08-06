package context.archive.compress.in;

import org.springframework.data.util.Pair;

import java.io.Closeable;
import java.io.IOException;
import java.util.Optional;

public interface InputNaturalOrderIterator extends Closeable {
    Optional<Pair<String, byte[]>> next() throws IOException;
}
