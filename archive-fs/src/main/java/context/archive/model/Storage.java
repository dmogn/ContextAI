package context.archive.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@NoArgsConstructor
@Data
public class Storage {
    private String name;
    private String path;
    private Long maxSize;
    private Integer depth;
}
