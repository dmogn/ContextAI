package context.archive.compress.random;

import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.apache.commons.compress.archivers.zip.ZipFile;

import java.io.File;
import java.io.IOException;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

public class FSFileArchiveZIP implements FSFileArchive {

    private final ZipFile zipFile;

    public FSFileArchiveZIP(File file) throws IOException {
        this.zipFile = new ZipFile(file);
    }

    @Override
    public Set<String> getEntries() {
        Set<String> entries = new TreeSet<>();
        zipFile.getEntriesInPhysicalOrder().asIterator().forEachRemaining(entry -> entries.add(entry.getName()));
        return entries;
    }

    public byte[] get(String filename) throws IOException {
        ZipArchiveEntry entry = zipFile.getEntry(filename);
        if (Objects.isNull(entry)) {
            return null;
        } else {
            return zipFile.getInputStream(entry).readAllBytes();
        }
    }

    @Override
    public void close() throws IOException {
        zipFile.close();
    }
}
