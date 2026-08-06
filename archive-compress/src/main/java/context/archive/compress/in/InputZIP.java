package context.archive.compress.in;

import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.apache.commons.compress.archivers.zip.ZipFile;
import org.springframework.data.util.Pair;

import java.io.File;
import java.io.IOException;
import java.util.Enumeration;
import java.util.Optional;

public class InputZIP implements InputNaturalOrderIterator {

    private final ZipFile zipFile;
    private final Enumeration<ZipArchiveEntry> entriesIterator;

    public InputZIP(File file) throws IOException {
        this.zipFile = new ZipFile(file);
        this.entriesIterator = zipFile.getEntriesInPhysicalOrder();
    }

    @Override
    public Optional<Pair<String, byte[]>> next() throws IOException {
        if (!entriesIterator.hasMoreElements()) {
            return Optional.empty();
        } else {
            ZipArchiveEntry entry = entriesIterator.nextElement();
            byte[] bytes = zipFile.getInputStream(entry).readAllBytes();
            return Optional.of(Pair.of(entry.getName(), bytes));
        }
    }

    @Override
    public void close() throws IOException {
        zipFile.close();
    }
}
