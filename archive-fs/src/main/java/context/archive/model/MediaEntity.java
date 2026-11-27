package context.archive.model;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;

import java.io.Serial;
import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.UUID;

@Getter
@Setter
@Entity
public class MediaEntity implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    @Id
    //@UuidGenerator(style = UuidGenerator.Style.TIME)
    //@GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "type")
    private MediaType type;

    @Column(name = "length")
    private Long length;

    @Column(name = "checksum")
    private String checksum;

    @Column(name = "original_source_type")
    private String originalSourceType;

    @Column(name = "original_source_path")
    private String originalSourcePath;

    @Column(name = "original_id")
    private String originalId;

    @Column(name = "body_text")
    private String bodyText;

    @Column(name = "archived")
    private Boolean archived;

    @Column(name = "archived")
    private Long archiveId;

    @Column(name = "compressed")
    private Boolean compressed;

    @Column(name = "file_path")
    private String filePath;

    @Column(name = "create_datetime", nullable = false)
    @Temporal(TemporalType.TIMESTAMP)
    private LocalDateTime createDatetime;
}
