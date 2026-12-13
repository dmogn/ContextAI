package context.archive.config;

import context.archive.model.Storage;
import lombok.Getter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Getter
@Configuration
@ConfigurationProperties(prefix = "context.archive.fs")
public class ArchiveConfig {

    @Value("${verifyChecksum:true}")
    private boolean verifyChecksum;

    @Value("${sizeLimitForSeparatedFile:256*1024}")
    private long sizeLimitForSeparatedFile;

    @Value("${sizeLimitForArchive:256*1024*1024}")
    private long sizeLimitForArchive;

    @Value("${countLimitForArchive:256*1024}")
    private long countLimitForArchive;

    @Value("${countLimitForFileSystemFolder:512}")
    private int countLimitForFileSystemFolder;

    private List<Storage> storages;
}
