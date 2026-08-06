package context.archive.compress.out;

import org.apache.commons.compress.archivers.zip.ZipArchiveEntry;
import org.apache.commons.compress.archivers.zip.ZipArchiveOutputStream;

import java.io.File;
import java.io.IOException;

public class OutputZIP implements Output {

    private final ZipArchiveOutputStream out;

    public OutputZIP(File file, int level) throws IOException {
        this.out = new ZipArchiveOutputStream(file);
        out.setLevel(level);
    }

    @Override
    public void writeNext(byte[] bytes, String filename) throws IOException {
        ZipArchiveEntry archiveEntry = new ZipArchiveEntry(filename);
        out.putArchiveEntry(archiveEntry);
        out.write(bytes);
        out.closeArchiveEntry();
    }

    @Override
    public void close() throws IOException {
        out.close();
    }
}
