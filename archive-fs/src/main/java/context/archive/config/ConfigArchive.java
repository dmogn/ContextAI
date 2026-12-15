package context.archive.config;

import context.archive.model.Storage;
import lombok.Getter;
import lombok.Setter;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Getter
@Setter
public class ConfigArchive {

    private UUID id;

    private String name;

    private boolean mirroringEnabled;

    private List<Storage> storages = new ArrayList<>();
}
