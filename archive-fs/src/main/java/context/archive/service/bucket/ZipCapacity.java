package context.archive.service.bucket;

import lombok.extern.slf4j.Slf4j;

@Slf4j
final class ZipCapacity {

    private static final long ENTRY_NAME_BYTES = 32L;
    private static final long LOCAL_HEADER_BYTES = 30L;
    private static final long DATA_DESCRIPTOR_BYTES = 16L;
    private static final long ZIP64_DATA_DESCRIPTOR_BYTES = 24L;
    private static final long LOCAL_ZIP64_EXTRA_BYTES = 20L;
    private static final long CENTRAL_HEADER_BYTES = 46L;
    private static final long CENTRAL_ZIP64_EXTRA_BYTES = 28L;
    private static final long END_OF_CENTRAL_DIRECTORY_BYTES = 22L;
    private static final long ZIP64_END_RECORDS_BYTES = 56L + 20L;
    private static final long UINT16_MAX = 0xFFFFL;
    private static final long UINT32_MAX = 0xFFFFFFFFL;

    private ZipCapacity() {
    }

    static long admissionReservation(long existingEntries, long contentBytes) {
        return admissionReservation(existingEntries, 0, contentBytes);
    }

    static long admissionReservation(long existingEntries, long currentOffset, long contentBytes) {
        try {
            long compressionBound = Math.addExact(contentBytes,
                    Math.addExact((contentBytes >> 12) + (contentBytes >> 14) + (contentBytes >> 25), 13L));
            boolean zip64Entry = contentBytes >= UINT32_MAX || compressionBound >= UINT32_MAX;
            long localEntry = Math.addExact(LOCAL_HEADER_BYTES + ENTRY_NAME_BYTES
                            + (zip64Entry ? LOCAL_ZIP64_EXTRA_BYTES + ZIP64_DATA_DESCRIPTOR_BYTES
                            : DATA_DESCRIPTOR_BYTES),
                    compressionBound);
            long entries = Math.incrementExact(existingEntries);
            long centralDirectoryOffset = Math.addExact(currentOffset, localEntry);
            long reservation = Math.addExact(localEntry, finalizationOverhead(entries, centralDirectoryOffset));
            if (zip64Entry) {
                log.trace("ZIP64 entry reservation applied: contentBytes={}, reservation={}", contentBytes, reservation);
            }
            return reservation;
        } catch (ArithmeticException e) {
            log.error("ZIP admission reservation overflow: existingEntries={}, currentOffset={}, contentBytes={}",
                    existingEntries, currentOffset, contentBytes, e);
            throw e;
        }
    }

    static long finalizationOverhead(long entries) {
        return finalizationOverhead(entries, 0);
    }

    static long finalizationOverhead(long entries, long centralDirectoryOffset) {
        try {
            long centralDirectory = Math.multiplyExact(entries,
                    CENTRAL_HEADER_BYTES + ENTRY_NAME_BYTES + CENTRAL_ZIP64_EXTRA_BYTES);
            long endRecords = END_OF_CENTRAL_DIRECTORY_BYTES
                    + (entries >= UINT16_MAX || centralDirectoryOffset >= UINT32_MAX
                    ? ZIP64_END_RECORDS_BYTES : 0);
            return Math.addExact(centralDirectory, endRecords);
        } catch (ArithmeticException e) {
            log.error("ZIP finalization overhead overflow: entries={}, centralDirectoryOffset={}",
                    entries, centralDirectoryOffset, e);
            throw e;
        }
    }
}
