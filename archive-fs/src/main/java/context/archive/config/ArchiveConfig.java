package context.archive.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.List;

@Getter
@Setter
@Configuration
@ConfigurationProperties(prefix = "context.archive.fs")
public class ArchiveConfig {

    private boolean verifyChecksum = true;

    private long sizeLimitForSeparatedFile = 256 * 1024;

    private long sizeLimitForArchive = 256 * 1024 * 1024;

    private long countLimitForArchive = 16 * 1024;

    private int countLimitForFileSystemFolder = 512;

    private List<ConfigArchive> archives = new ArrayList<>();
}
