package context.archive.compress;

import context.archive.compress.in.*;
import context.archive.compress.out.Output;
import context.archive.compress.out.Output7Z;
import context.archive.compress.out.OutputZIP;
import context.archive.compress.out.OutputZIPJDK;
import context.archive.compress.random.FSFileArchive;
import context.archive.compress.random.FSFileArchive7Z;
import context.archive.compress.random.FSFileArchiveZIP;
import context.archive.compress.random.FSFileArchiveZIP4J;
import context.archive.compress.random.FSFileArchiveZIPJDK;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.zip.Deflater;

public class ArchiveFactory {
    public static enum ArchiveImplementation {
        ZIP,
        ZIPJDK,
        ZIP4J,
        ZIP7Z
    }

    public InputNaturalOrderIterator initInputNaturalOrderIterator(ArchiveImplementation implementation, File archive) {
        try {
            return switch (implementation) {
                case ZIP -> new InputZIP(archive);
                case ZIPJDK -> new InputZIPJDK(archive);
                case ZIP4J -> new InputZIP4J(archive);
                case ZIP7Z -> new Input7Z(archive);
            };
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public Output initOutput(ArchiveImplementation implementation, File archive) {
        try {
            return switch (implementation) {
                case ZIP -> new OutputZIP(archive, Deflater.DEFAULT_COMPRESSION);
                case ZIPJDK -> new OutputZIPJDK(archive, Deflater.DEFAULT_COMPRESSION);
                case ZIP4J -> new FSFileArchiveZIP4J(archive);
                case ZIP7Z -> new Output7Z(archive);
            };
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public FSFileArchive initFSFileArchive(ArchiveImplementation implementation, File archive) {
        try {
            return switch (implementation) {
                case ZIP -> new FSFileArchiveZIP(archive);
                case ZIPJDK -> new FSFileArchiveZIPJDK(archive);
                case ZIP4J -> new FSFileArchiveZIP4J(archive);
                case ZIP7Z -> new FSFileArchive7Z(archive);
            };
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
