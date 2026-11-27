package context.archive.model;

import lombok.Builder;
import lombok.Getter;
import lombok.Setter;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Hi level Archive.
 */
@Getter
@Setter
@Builder
public class Archive {
    private UUID id;

    private String name;

    private LocalDateTime createdAt;
}
