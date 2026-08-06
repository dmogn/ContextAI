package context.archive.model;

import lombok.Builder;
import lombok.Getter;

import java.util.UUID;

/**
 * Media archiving grouped by archive Bucket on low level for fast access.
 * Sample of bucket: ZIP.
 */
@Getter
@Builder
public class Bucket {
    private UUID id;

    long mediaCount;

    long size;
}
