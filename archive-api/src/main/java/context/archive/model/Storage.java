package context.archive.model;

import lombok.*;

/**
 * Область хранения на физическом носителе (директория на диске).
 * На одном носителе не должно быть несколько областей хранения, т.к. механизм дублирования записей может начать дублировать на одном носителе.
 */
@AllArgsConstructor
@NoArgsConstructor
@Getter
@Setter
public class Storage {
    private String name;
    private String path;
    private Long maxSize;
}
