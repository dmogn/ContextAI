package context.archive.compress.in;

import org.apache.commons.compress.archivers.sevenz.SevenZArchiveEntry;
import org.apache.commons.compress.archivers.sevenz.SevenZFile;
import org.springframework.data.util.Pair;

import java.io.File;
import java.io.IOException;
import java.util.Objects;
import java.util.Optional;

public class Input7Z implements InputNaturalOrderIterator {

    private final SevenZFile zipFile;

    public Input7Z(File file) throws IOException {

        this.zipFile = new SevenZFile(file);
    }

    @Override
    public Optional<Pair<String, byte[]>> next() throws IOException {
        SevenZArchiveEntry entry = zipFile.getNextEntry();
        if (Objects.isNull(entry)) {
            return Optional.empty();
        } else {
            byte[] bytes = zipFile.getInputStream(entry).readAllBytes();
            return Optional.of(Pair.of(entry.getName(), bytes));
        }
    }

    @Override
    public void close() throws IOException {
        zipFile.close();
    }
}
