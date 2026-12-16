package context.archive.service.bucket;

import context.archive.model.BucketEntity;
import context.archive.model.BucketState;
import context.archive.model.Storage;
import context.archive.service.io.StorageService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Clock;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ZipCapacityTest {

    @Test
    @SuppressWarnings("unchecked")
    void physicalEntryCountDrivesZip64ReservationAtThreshold(@TempDir Path root) {
        long physicalReservation = ZipCapacity.admissionReservation(0xFFFFL, 0, 0);
        StorageService storage = new StorageService(
                new Storage("disk", root.toString(), physicalReservation - 1), 2);
        BucketEntity bucket = new BucketEntity();
        bucket.setId(UUID.randomUUID());
        bucket.setArchiveId(UUID.randomUUID());
        bucket.setState(BucketState.ACTIVE);
        bucket.setMediaCount(0L);
        bucket.setSize(0L);
        bucket.setCreatedAt(LocalDateTime.now());
        bucket.setLastWriteAt(bucket.getCreatedAt());
        ActiveBucket active = new ActiveBucket(bucket, List.of(storage), 2, Clock.systemUTC());
        try {
            Field countsField = ReflectionUtils.findField(ActiveBucket.class, "physicalEntryCounts");
            assertThat(countsField).isNotNull();
            Map<String, Long> physicalCounts = (Map<String, Long>) ReflectionTestUtils.getField(
                    active, "physicalEntryCounts");
            assertThat(physicalCounts).isNotNull();
            physicalCounts.put("disk", 0xFFFFL);

            assertThat(active.hasCapacity(0)).isFalse();
        } finally {
            active.close();
        }
    }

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
