package context.archive.model;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serial;
import java.io.Serializable;
import java.util.UUID;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Embeddable
public class LocationId implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    @Column(name = "object_id", nullable = false)
    private UUID objectId;

    @Column(name = "storage_name", nullable = false)
    private String storageName;
}
