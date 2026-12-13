package context.archive.compress.in;

import context.archive.compress.random.FSFileArchiveZIP4J;
import org.springframework.data.util.Pair;

import java.io.File;
import java.io.IOException;
import java.util.Iterator;
import java.util.Optional;

public class InputZIP4J implements InputNaturalOrderIterator {

    private final FSFileArchiveZIP4J zip4j;
    private final Iterator<String> entries;

    public InputZIP4J(File archive) throws IOException {
        zip4j = new FSFileArchiveZIP4J(archive);
        entries = zip4j.getEntries().iterator();
    }

    @Override
    public Optional<Pair<String, byte[]>> next() throws IOException {
        if (!entries.hasNext()) {
            return Optional.empty();
        }
        String filename = entries.next();
        return Optional.of(Pair.of(filename, zip4j.get(filename)));
    }

    @Override
    public void close() throws IOException {
        zip4j.close();
    }
}
