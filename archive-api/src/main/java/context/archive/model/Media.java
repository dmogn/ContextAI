package context.archive.model;

import lombok.Builder;
import lombok.Getter;
import lombok.Setter;

import java.io.Serial;
import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.UUID;

@Getter
@Setter
@Builder
public class Media implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private UUID id;

    private MediaType type;

    private Long length;

    private String checksum;

    private String originalSourceType;

    private String originalSourcePath;

    private String originalId;

    private String bodyText;

    private LocalDateTime createdAt;

}
