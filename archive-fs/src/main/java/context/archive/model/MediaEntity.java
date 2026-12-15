package context.archive.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.Setter;

import java.io.Serial;
import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.UUID;

@Getter
@Setter
@Entity
@Table(name = "media")
public class MediaEntity implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    @Id
    private UUID id;

    @Column(name = "archive_id", nullable = false)
    private UUID archiveId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private MediaType type;

    @Column(nullable = false)
    private Long length;

    @Column(nullable = false, length = 64)
    private String checksum;

    @Column(name = "original_source_type")
    private String originalSourceType;

    @Column(name = "original_source_path", columnDefinition = "TEXT")
    private String originalSourcePath;

    @Column(name = "original_id")
    private String originalId;

    @Column(name = "body_text", columnDefinition = "TEXT")
    private String bodyText;

    @Enumerated(EnumType.STRING)
    @Column(name = "storage_mode", nullable = false, length = 16)
    private StorageMode storageMode;

    @Column(name = "bucket_id")
    private UUID bucketId;

    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt;

    @Column(name = "search_text", columnDefinition = "TEXT")
    private String searchText;

    private byte[] embedding;
}
