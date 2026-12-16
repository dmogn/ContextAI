package context.archive.service.bucket;

final class ZipCapacity {

    private static final long ENTRY_NAME_BYTES = 32L;
    private static final long LOCAL_HEADER_BYTES = 30L;
    private static final long DATA_DESCRIPTOR_BYTES = 16L;
    private static final long CENTRAL_HEADER_BYTES = 46L;
    private static final long END_OF_CENTRAL_DIRECTORY_BYTES = 22L;

    private ZipCapacity() {
    }

    static long admissionReservation(long existingEntries, long contentBytes) {
        long compressionBound = Math.addExact(contentBytes,
                Math.addExact((contentBytes >> 12) + (contentBytes >> 14) + (contentBytes >> 25), 13L));
        long localEntry = Math.addExact(LOCAL_HEADER_BYTES + ENTRY_NAME_BYTES + DATA_DESCRIPTOR_BYTES,
                compressionBound);
        return Math.addExact(localEntry, finalizationOverhead(Math.incrementExact(existingEntries)));
    }

    static long finalizationOverhead(long entries) {
        return Math.addExact(Math.multiplyExact(entries, CENTRAL_HEADER_BYTES + ENTRY_NAME_BYTES),
                END_OF_CENTRAL_DIRECTORY_BYTES);
    }
}
