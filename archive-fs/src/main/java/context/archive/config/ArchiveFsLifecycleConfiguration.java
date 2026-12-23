package context.archive.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Clock;

@Configuration
@EnableScheduling
@Slf4j
public class ArchiveFsLifecycleConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public Clock archiveClock() {
        log.debug("No custom Clock bean found; registering UTC clock for archive lifecycle");
        return Clock.systemUTC();
    }
}
