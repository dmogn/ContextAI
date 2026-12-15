package context.archive.service.io;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.UUID;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class FilePathStrategyTest {

    /**
     * UUID with bytes 01 02 03 .. 10, so every expected directory name is easy to trace.
     */
    private static final UUID SAMPLE = new UUID(0x0102030405060708L, 0x090A0B0C0D0E0F10L);

    private static final String SAMPLE_HEX = "0102030405060708090a0b0c0d0e0f10";

    private static final char FOREIGN_SEPARATOR = File.separatorChar == '/' ? '\\' : '/';

    @Test
    void filePathWithZeroDepthContainsOnlyHexFileName() {
        String path = FilePathStrategy.filePath(SAMPLE, 0);

        assertThat(path).isEqualTo(SAMPLE_HEX + ".bin");
        assertThat(countSeparators(path)).isZero();
    }

    @Test
    void archiveFilePathWithZeroDepthContainsOnlyHexFileNameWithZipExtension() {
        String path = FilePathStrategy.archiveFilePath(SAMPLE, 0);

        assertThat(path).isEqualTo(SAMPLE_HEX + ".zip");
        assertThat(countSeparators(path)).isZero();
    }

    @Test
    void filePathWithFullDepthOfFifteenBuildsOneDirectoryPerUuidByte() {
        String path = FilePathStrategy.filePath(SAMPLE, 15);

        String[] dirs = {"2", "3", "4", "5", "6", "7", "8", "9", "a", "b", "c", "d", "e", "f", "10"};
        String expected = joinPath(dirs) + File.separator + SAMPLE_HEX + ".bin";

        assertThat(path).isEqualTo(expected);
        assertThat(countSeparators(path)).isEqualTo(15);
    }

    @Test
    void filePathWithFullDepthSplitsIntoFifteenDirectoriesAndFileName() {
        String path = FilePathStrategy.filePath(SAMPLE, 15);

        String[] segments = path.split(Pattern.quote(File.separator), -1);

        assertThat(segments).hasSize(16);
        assertThat(segments[segments.length - 1]).isEqualTo(SAMPLE_HEX + ".bin");
        assertThat(segments).filteredOn(String::isEmpty).isEmpty();
    }

    @Test
    void filePathUsesPlatformPathSeparator() {
        String path = FilePathStrategy.filePath(SAMPLE, 3);

        assertThat(path).isEqualTo(joinPath("2", "3", "4", SAMPLE_HEX + ".bin"));
        assertThat(path).contains(String.valueOf(File.separatorChar));
        assertThat(path).doesNotContain(String.valueOf(FOREIGN_SEPARATOR));
        assertThat(path).doesNotStartWith(File.separator);
    }

    @Test
    void filePathSeparatorCountEqualsPathDepth() {
        assertThat(countSeparators(FilePathStrategy.filePath(SAMPLE, 1))).isEqualTo(1);
        assertThat(countSeparators(FilePathStrategy.filePath(SAMPLE, 5))).isEqualTo(5);
        assertThat(countSeparators(FilePathStrategy.filePath(SAMPLE, 15))).isEqualTo(15);
    }

    @Test
    void filePathFirstDirectoryUsesSecondUuidByte() {
        String path = FilePathStrategy.filePath(SAMPLE, 1);

        // uuidToDirName(uuid, 0) reads byte 1, so the first byte (0x01) is not used by any directory
        assertThat(path).isEqualTo(joinPath("2", SAMPLE_HEX + ".bin"));
    }

    @Test
    void entryNameIsDashlessLowercaseHexWithoutExtension() {
        assertThat(FilePathStrategy.entryName(SAMPLE))
                .isEqualTo(SAMPLE_HEX)
                .matches("[0-9a-f]{32}");
    }

    @Test
    void filePathFileNameIsDashlessLowercaseHexOfUuid() {
        UUID uuid = UUID.fromString("01234567-89ab-cdef-fedc-ba9876543210");

        String path = FilePathStrategy.filePath(uuid, 0);

        assertThat(path).isEqualTo("0123456789abcdeffedcba9876543210.bin");
        assertThat(path).matches("[0-9a-f]{32}\\.bin");
    }

    @Test
    void filePathFileNameDoesNotDependOnPathDepth() {
        String fileName = SAMPLE_HEX + ".bin";

        assertThat(FilePathStrategy.filePath(SAMPLE, 0)).endsWith(fileName);
        assertThat(FilePathStrategy.filePath(SAMPLE, 5)).endsWith(fileName);
        assertThat(FilePathStrategy.filePath(SAMPLE, 15)).endsWith(fileName);
    }

    @Test
    void filePathDirectoryNamesUseAbsoluteValueOfSignedByte() {
        // bytes: 80 00 00 00 00 00 00 00 | ff ff ff ff ff ff ff ff
        // directories read bytes 1..15: seven 0x00 (-> "0") and eight 0xff (-> "1")
        // NOTE: Math.abs is not injective (0x01 and 0xff both map to "1"), this pins current behavior
        UUID uuid = new UUID(0x8000000000000000L, -1L);

        String path = FilePathStrategy.filePath(uuid, 15);

        String[] dirs = {"0", "0", "0", "0", "0", "0", "0", "1", "1", "1", "1", "1", "1", "1", "1"};
        String expected = joinPath(dirs) + File.separator + "8000000000000000ffffffffffffffff.bin";

        assertThat(path).isEqualTo(expected);
    }

    @Test
    void filePathRejectsNegativeDepth() {
        assertThatIllegalArgumentException().isThrownBy(() -> FilePathStrategy.filePath(SAMPLE, -1));
        assertThatIllegalArgumentException().isThrownBy(() -> FilePathStrategy.archiveFilePath(SAMPLE, -1));
    }

    @Test
    void filePathRejectsDepthAboveFifteen() {
        assertThatIllegalArgumentException().isThrownBy(() -> FilePathStrategy.filePath(SAMPLE, 16));
        assertThatIllegalArgumentException().isThrownBy(() -> FilePathStrategy.archiveFilePath(SAMPLE, 16));
    }

    @Test
    void filePathIsDeterministicForSameIdAndDepth() {
        assertThat(FilePathStrategy.filePath(SAMPLE, 5)).isEqualTo(FilePathStrategy.filePath(SAMPLE, 5));
    }

    @Test
    void filePathDiffersForDifferentIds() {
        UUID other = new UUID(0x0102030405060708L, 0x090A0B0C0D0E0F11L);

        assertThat(FilePathStrategy.filePath(SAMPLE, 5)).isNotEqualTo(FilePathStrategy.filePath(other, 5));
    }

    private static String joinPath(String... segments) {
        return String.join(File.separator, segments);
    }

    private static long countSeparators(String path) {
        return path.chars().filter(c -> c == File.separatorChar).count();
    }
}

