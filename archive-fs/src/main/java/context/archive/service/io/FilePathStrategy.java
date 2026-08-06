package context.archive.service.io;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.UUID;

public class FilePathStrategy {
    public static String filePath(UUID id, int pathDepth) {
        return filePath(id, pathDepth, ".bin");
    }

    public static String archivePath(UUID archiveId, int pathDepth) {
        return filePath(archiveId, pathDepth, ".zip");
    }

    public static String archiveFilePath(UUID id, int pathDepth) {
        return filePath(id, pathDepth, "");
    }

    private static String filePath(UUID id, int pathDepth, String extension) {
        StringBuilder path = new StringBuilder();
        for (int i = 0; i < pathDepth; i++) {
            path.append(uuidToDirName(id, i));
            path.append(File.separator);
        }
        path.append(uuidToBase64(id));
        path.append(extension);
        return path.toString();
    }

    private static String uuidToDirName(UUID uuid, int level) {
        if (level < 0 || level >= 16) {
            throw new IllegalArgumentException("level should be between 0 and 15");
        }
        ByteBuffer bb = ByteBuffer.wrap(new byte[16]);
        bb.putLong(uuid.getMostSignificantBits());
        bb.putLong(uuid.getLeastSignificantBits());
        int name = Math.abs(bb.get(level));
        return Integer.toHexString(name);
    }

    private static String uuidToBase64(UUID uuid) {
        ByteBuffer bb = ByteBuffer.wrap(new byte[16]);
        bb.putLong(uuid.getMostSignificantBits());
        bb.putLong(uuid.getLeastSignificantBits());
        return Base64.getEncoder().encodeToString(bb.array());
    }

    private static UUID uuidFromBase64(String str) {
        byte[] bytes = Base64.getDecoder().decode(str);
        ByteBuffer bb = ByteBuffer.wrap(bytes);
        return new UUID(bb.getLong(), bb.getLong());
    }
}
