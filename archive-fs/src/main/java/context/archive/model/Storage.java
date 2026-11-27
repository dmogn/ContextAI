package context.archive.model;

import lombok.*;

@AllArgsConstructor
@NoArgsConstructor
@Getter
@Setter
public class Storage {
    private String name;
    private String path;
    private Long maxSize;
    private Integer depth;
}
