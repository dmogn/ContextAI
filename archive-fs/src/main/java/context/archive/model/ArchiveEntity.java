package context.archive.model;

import jakarta.persistence.*;
import lombok.Data;

import java.io.Serial;
import java.io.Serializable;

@Data
@Entity
public class ArchiveEntity implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE)
    @Column(name = "archive_id")
    private Long archiveId;

    @Column(name = "channel_id")
    private Integer channelId;

    @Column(name = "storage_name")
    private String storageName;

}
