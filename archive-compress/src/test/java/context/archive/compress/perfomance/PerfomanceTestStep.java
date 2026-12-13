package context.archive.compress.perfomance;

import context.archive.compress.ArchiveFactory;
import context.archive.compress.ArchiveFactory.ArchiveImplementation;
import context.archive.compress.in.InputNaturalOrderIterator;
import context.archive.compress.out.Output;
import context.archive.compress.random.FSFileArchive;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.util.Pair;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;

@RequiredArgsConstructor
public class PerfomanceTestStep implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(PerfomanceTestStep.class);

    private static final int FILES_COUNT = 10;

    private static final int CONTENT_SIZE = 10_000;

    private static final int MIN_WORD_LENGTH = 1;

    private static final int MAX_WORD_LENGTH = 8;

    private final ArchiveImplementation implementation;

    @Override
    public void run() {
        ArchiveFactory factory = new ArchiveFactory();
        File source = createTempArchive();
        File target = createTempArchive();
        try {
            writeSourceArchive(factory, source);
            try (InputNaturalOrderIterator iterator = factory.initInputNaturalOrderIterator(implementation, source);
                 FSFileArchive archive = factory.initFSFileArchive(implementation, source);
                 Output output = factory.initOutput(implementation, target)) {
                compressSequentially(output, iterator);
                readRandomly(archive);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            delete(source);
            delete(target);
        }
    }

    private File createTempArchive() {
        try {
            File archive = File.createTempFile("perfomance-" + implementation.name().toLowerCase() + "-", ".archive");
            archive.deleteOnExit();
            return archive;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void writeSourceArchive(ArchiveFactory factory, File archive) throws IOException {
        try (Output output = factory.initOutput(implementation, archive)) {
            for (int i = 0; i < FILES_COUNT; i++) {
                output.writeNext(createTextContent(i, CONTENT_SIZE), "file-" + i + ".txt");
            }
        }
    }

    private void compressSequentially(Output output, InputNaturalOrderIterator iterator) {
        long startNanos = System.nanoTime();
        int entries = 0;
        long bytes = 0;
        try {
            Optional<Pair<String, byte[]>> next = iterator.next();
            while (next.isPresent()) {
                Pair<String, byte[]> entry = next.get();
                output.writeNext(entry.getSecond(), entry.getFirst());
                entries++;
                bytes += entry.getSecond().length;
                next = iterator.next();
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        log.info("{}: sequential compression of {} entries ({} bytes) in {} ms", implementation, entries, bytes, elapsedMillis);
    }

    private void readRandomly(FSFileArchive archive) {
        Set<String> entries = archive.getEntries();
        long startNanos = System.nanoTime();
        long bytes = 0;
        try {
            for (String filename : entries) {
                byte[] content = archive.get(filename);
                bytes += content == null ? 0 : content.length;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        log.info("{}: random access read of {} entries ({} bytes) in {} ms", implementation, entries.size(), bytes, elapsedMillis);
    }

    private byte[] createTextContent(int randomInitialization, int size) {
        if (size <= 0) {
            return new byte[0];
        }
        Random random = new Random(randomInitialization);
        StringBuilder text = new StringBuilder(size);
        while (text.length() < size) {
            int wordLength = MIN_WORD_LENGTH + random.nextInt(MAX_WORD_LENGTH - MIN_WORD_LENGTH + 1);
            for (int i = 0; i < wordLength && text.length() < size; i++) {
                text.append((char) ('a' + random.nextInt(26)));
            }
            if (text.length() < size) {
                text.append(' ');
            }
        }
        return text.toString().getBytes(StandardCharsets.UTF_8);
    }

    private void delete(File file) {
        if (file.exists() && !file.delete()) {
            log.warn("{}: cannot delete temporary archive {}", implementation, file.getAbsolutePath());
        }
    }
}
