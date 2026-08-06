package context.archive.compress.random;

import java.io.File;
import java.io.IOException;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

public class FSFileArchiveZIPJDK implements FSFileArchive {

    private final ZipFile zipFile;

    public FSFileArchiveZIPJDK(File file) throws IOException {
        this.zipFile = new ZipFile(file);
    }

    @Override
    public Set<String> getEntries() {
        Set<String> entries = new TreeSet<>();
        zipFile.entries().asIterator().forEachRemaining(entry -> entries.add(entry.getName()));
        return entries;
    }

    @Override
    public byte[] get(String filename) throws IOException {
        ZipEntry entry = zipFile.getEntry(filename);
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
