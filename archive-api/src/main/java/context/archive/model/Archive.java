package context.archive.model;

import lombok.Data;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Hi level Archive.
 */
@Data
public class Archive {
    private UUID id;

    private String name;

    private LocalDateTime createdAt;
}
