package context.archive.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@Getter
@Setter
@Configuration
@ConfigurationProperties(prefix = "context.archive.fs")
public class ArchiveConfig {

    private boolean verifyChecksum = true;

    private long sizeLimitForInlineText = 64 * 1024;

    private long sizeLimitForSeparatedFile = 256 * 1024;

    private long sizeLimitForArchive = 256 * 1024 * 1024;

    private long countLimitForArchive = 16 * 1024;

    private int pathDepth = 2;

    private Duration bucketIdleTimeout = Duration.ofSeconds(60);

    private Duration bucketMaxLifetime = Duration.ofMinutes(15);

    private double rebalanceTargetFillRatio = 0.8;

    private List<ConfigArchive> archives = new ArrayList<>();
}
