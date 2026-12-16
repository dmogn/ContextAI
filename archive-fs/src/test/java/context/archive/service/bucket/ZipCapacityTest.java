package context.archive.service.bucket;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ZipCapacityTest {

    @Test
    void smallEntryReservationIncludesCentralZip64Extra() {
        long compressionBound = 1000L + 13L;

        assertThat(ZipCapacity.admissionReservation(0, 1000L))
                .isEqualTo(30L + 32L + 16L + compressionBound + 46L + 32L + 28L + 22L);
        assertThat(ZipCapacity.finalizationOverhead(1))
                .isEqualTo(46L + 32L + 28L + 22L);
    }

    @Test
    void addsZip64EndRecordsAtEntryCountThreshold() {
        assertThat(ZipCapacity.finalizationOverhead(0xFFFEL, 0))
                .isEqualTo(0xFFFEL * (46L + 32L + 28L) + 22L);
        assertThat(ZipCapacity.finalizationOverhead(0xFFFFL, 0))
                .isEqualTo(0xFFFFL * (46L + 32L + 28L) + 22L + 56L + 20L);
    }

    @Test
    void addsZip64EndRecordsAtCentralOffsetThreshold() {
        assertThat(ZipCapacity.finalizationOverhead(1, 0xFFFFFFFEL))
                .isEqualTo(46L + 32L + 28L + 22L);
        assertThat(ZipCapacity.finalizationOverhead(1, 0xFFFFFFFFL))
                .isEqualTo(46L + 32L + 28L + 22L + 56L + 20L);
    }

    @Test
    void largeContentReservationIncludesZip64EntryStructures() {
        long contentBytes = 0xFFFFFFFFL;
        long compressionBound = contentBytes + (contentBytes >> 12) + (contentBytes >> 14)
                + (contentBytes >> 25) + 13L;

        assertThat(ZipCapacity.admissionReservation(0, 0, contentBytes))
                .isEqualTo(30L + 32L + 20L + 24L + compressionBound
                        + 46L + 32L + 28L + 22L + 56L + 20L);
    }

    @Test
    void admissionUsesCurrentOffsetForZip64EndRecordThreshold() {
        assertThat(ZipCapacity.admissionReservation(0, 0xFFFFFFFFL, 0))
                .isEqualTo(30L + 32L + 16L + 13L + 46L + 32L + 28L + 22L + 56L + 20L);
    }
}
