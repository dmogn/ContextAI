package context.archive.service.io;

import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.UUID;

@Slf4j
public class FilePathStrategy {

    private static final String BINARY_MEDIA_EXTENSION = ".bin";

    private static final String ARCHIVE_EXTENSION = ".zip";

    public static String filePath(UUID id, int pathDepth) {
        return filePath(id, pathDepth, BINARY_MEDIA_EXTENSION);
    }

    public static String entryName(UUID id) {
        return toHexString(id);
    }

    public static String archiveFilePath(UUID id, int pathDepth) {
        return filePath(id, pathDepth, ARCHIVE_EXTENSION);
    }

    private static String filePath(UUID id, int pathDepth, String extension) {
        validatePathDepth(pathDepth);
        StringBuilder path = new StringBuilder();
        for (int i = 0; i < pathDepth; i++) {
            path.append(uuidToDirName(id, i));
            path.append(File.separator);
        }
        path.append(toHexString(id));
        path.append(extension);
        return path.toString();
    }

    static void validatePathDepth(int pathDepth) {
        if (pathDepth < 0 || pathDepth > 15) {
            log.warn("Rejecting invalid path depth {}", pathDepth);
            throw new IllegalArgumentException("pathDepth must be between 0 and 15");
        }
    }

    private static String uuidToDirName(UUID uuid, int level) {
        if (level < 0 || level >= 16) {
            log.warn("Rejecting invalid UUID directory level {}", level);
            throw new IllegalArgumentException("level should be between 0 and 15");
        }
        return toHexStringOnLevel(uuid, level+1);
    }

    private static String toHexStringOnLevel(UUID uuid, int level) {
        ByteBuffer bb = ByteBuffer.wrap(new byte[16]);
        bb.putLong(uuid.getMostSignificantBits());
        bb.putLong(uuid.getLeastSignificantBits());
        int name = Math.abs(bb.get(level));
        return Integer.toHexString(name);
    }

    private static String toHexString(UUID uuid) {
        return String.format("%016x%016x", uuid.getMostSignificantBits(), uuid.getLeastSignificantBits());
    }
}
