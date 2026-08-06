package context.archive.compress.out;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

public class OutputZIPJDK implements Output {

    private final FileOutputStream fos;
    private final ZipOutputStream out;

    public OutputZIPJDK(File file, int level) throws IOException {
        this.fos = new FileOutputStream(file);
        this.out = new ZipOutputStream(fos);
        out.setLevel(level);
    }

    @Override
    public void writeNext(byte[] bytes, String filename) throws IOException {
        ZipEntry zipEntry = new ZipEntry(filename);
        out.putNextEntry(zipEntry);
        out.write(bytes);
        out.closeEntry();
    }

    @Override
    public void close() throws IOException {
        out.close();
    }
}
