package context.archive.compress.out;

import lombok.RequiredArgsConstructor;
import org.apache.commons.compress.archivers.sevenz.SevenZArchiveEntry;
import org.apache.commons.compress.archivers.sevenz.SevenZMethod;
import org.apache.commons.compress.archivers.sevenz.SevenZOutputFile;

import java.io.File;
import java.io.IOException;

@RequiredArgsConstructor
public class Output7Z implements Output {


    private final SevenZOutputFile out;

    public Output7Z(File file) throws IOException {
        this(file, SevenZMethod.BZIP2);
    }

    public Output7Z(File file, SevenZMethod method) throws IOException {
        this.out = new SevenZOutputFile(file);
        out.setContentCompression(method);
    }

    @Override
    public void writeNext(byte[] bytes, String filename) throws IOException {
        SevenZArchiveEntry archiveEntry = new SevenZArchiveEntry();
        archiveEntry.setName(filename);
        archiveEntry.setDirectory(false);
        archiveEntry.setHasAccessDate(false);
        archiveEntry.setHasCrc(false);
        archiveEntry.setHasLastModifiedDate(false);
        archiveEntry.setHasWindowsAttributes(false);
        archiveEntry.setHasCreationDate(false);
        out.putArchiveEntry(archiveEntry);
        out.write(bytes);
        out.closeArchiveEntry();
    }

    @Override
    public void close() throws IOException {
        out.close();
    }
}
