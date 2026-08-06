package context.data.tg.config;

import it.tdlight.Init;
import it.tdlight.Log;
import it.tdlight.Slf4JLogMessageHandler;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import jakarta.annotation.PostConstruct;

@Getter
@Configuration
@Slf4j
@ConfigurationProperties(prefix = "context.loader.tg")
public class TgConfig {

    @Value(("${adminId:667900586"))
    private long adminId;

    @PostConstruct
    public void init() {
        try {
            // Initialize TDLight native libraries
            Init.init();

            // Set the log level
            Log.setLogMessageHandler(1, new Slf4JLogMessageHandler());
        } catch (Exception e) {
            log.error("tdlight initialization exception", e);
        }
    }
}
