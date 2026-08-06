package context.archive.compress.in;

import org.springframework.data.util.Pair;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.Optional;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

public class InputZIPJDK implements InputNaturalOrderIterator {

    private final InputStream fis;
    private final ZipInputStream in;

    public InputZIPJDK(File file) throws IOException {
        this.fis = new FileInputStream(file);
        this.in = new ZipInputStream(fis);
    }

    @Override
    public Optional<Pair<String, byte[]>> next() throws IOException {
        ZipEntry zipEntry = in.getNextEntry();
        if (Objects.isNull(zipEntry)) {
            return Optional.empty();
        } else {
            String filename = zipEntry.getName();
            byte[] bytes = in.readNBytes((int) zipEntry.getSize());
            in.closeEntry();
            return Optional.of(Pair.of(filename, bytes));
        }
    }

    @Override
    public void close() throws IOException {
        in.close();
        fis.close();
    }
}
