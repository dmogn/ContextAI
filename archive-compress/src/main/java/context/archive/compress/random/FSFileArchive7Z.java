package context.archive.compress.random;

import org.apache.commons.compress.archivers.sevenz.SevenZArchiveEntry;
import org.apache.commons.compress.archivers.sevenz.SevenZFile;
import org.apache.commons.compress.archivers.sevenz.SevenZFileOptions;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

public class FSFileArchive7Z implements FSFileArchive {

    private final SevenZFile zipFile;
    private final Map<String, SevenZArchiveEntry> entriesMap;

    public FSFileArchive7Z(File file) throws IOException {
        SevenZFileOptions options = SevenZFileOptions.builder().withTryToRecoverBrokenArchives(true).build();
        this.zipFile = new SevenZFile(file, options);
        this.entriesMap = new TreeMap<>();
        Iterable<SevenZArchiveEntry> iterable = zipFile.getEntries();
        iterable.forEach(entry -> entriesMap.put(entry.getName(), entry));
    }

    @Override
    public final Set<String> getEntries() {
        return entriesMap.keySet();
    }

    public byte[] get(String filename) throws IOException {
        if (!entriesMap.containsKey(filename)) {
            throw new IllegalArgumentException("file not found in the archive " + zipFile.getDefaultName());
        }
        InputStream is = zipFile.getInputStream(entriesMap.get(filename));
        return is.readAllBytes();
    }

    @Override
    public void close() throws IOException {
        zipFile.close();
    }
}
