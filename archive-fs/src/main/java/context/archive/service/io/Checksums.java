package context.archive.service.io;

import lombok.extern.slf4j.Slf4j;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

@Slf4j
public final class Checksums {

    private Checksums() {
    }

    public static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            log.error("SHA-256 algorithm is unavailable", e);
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    public static boolean matches(byte[] bytes, String checksum) {
        boolean matches = sha256(bytes).equalsIgnoreCase(checksum);
        if (!matches) {
            log.debug("Content checksum does not match expected value");
        }
        return matches;
    }
}
