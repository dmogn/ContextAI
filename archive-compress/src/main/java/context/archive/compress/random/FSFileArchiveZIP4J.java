package context.archive.compress.random;

import context.archive.compress.out.Output;
import net.lingala.zip4j.ZipFile;
import net.lingala.zip4j.exception.ZipException;
import net.lingala.zip4j.model.FileHeader;
import net.lingala.zip4j.model.ZipParameters;
import net.lingala.zip4j.model.enums.CompressionLevel;
import net.lingala.zip4j.model.enums.CompressionMethod;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

public class FSFileArchiveZIP4J implements FSFileArchive, Output {

    private final ZipFile zipFile;

    public FSFileArchiveZIP4J(File file) throws IOException {
        boolean exist = file.exists();
        this.zipFile = new ZipFile(file);
        if (!exist) {
            zipFile.setCharset(StandardCharsets.UTF_8);
        }
    }

    @Override
    public Set<String> getEntries() {
        Set<String> entries = new TreeSet<>();
        try {
            zipFile.getFileHeaders().forEach(file -> entries.add(file.getFileName()));
        } catch (ZipException e) {
            throw new RuntimeException(e.getMessage());
        }
        return entries;
    }

    public byte[] get(String filename) throws IOException {
        FileHeader fileHeader = zipFile.getFileHeader(filename);
        if (Objects.isNull(fileHeader)) {
            return null;
        } else {
            return zipFile.getInputStream(fileHeader).readAllBytes();
        }
    }

    @Override
    public void writeNext(byte[] bytes, String filename) throws IOException {
        ZipParameters parameters = new ZipParameters();
        parameters.setFileNameInZip(filename);
        parameters.setOverrideExistingFilesInZip(true);
        parameters.setCompressionMethod(CompressionMethod.DEFLATE);
        parameters.setCompressionLevel(CompressionLevel.ULTRA);
        ByteArrayInputStream inputStream = new ByteArrayInputStream(bytes);
        zipFile.addStream(inputStream, parameters);
    }

    public void writeNextNoCompression(byte[] bytes, String filename) throws IOException {
        ZipParameters parameters = new ZipParameters();
        parameters.setFileNameInZip(filename);
        parameters.setOverrideExistingFilesInZip(true);
        parameters.setCompressionMethod(CompressionMethod.STORE);
        parameters.setCompressionLevel(CompressionLevel.NO_COMPRESSION);
        ByteArrayInputStream inputStream = new ByteArrayInputStream(bytes);
        zipFile.addStream(inputStream, parameters);
    }

    @Override
    public void close() throws IOException {
        zipFile.close();
    }

}
