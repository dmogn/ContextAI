package context.archive.config;

import context.archive.model.Storage;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ArchiveConfigTest {

    private static final UUID ARCHIVE_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");

    @Test
    void bindsDefaultsWhenNoPropertiesConfigured() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class))
                .withUserConfiguration(ArchiveConfig.class)
                .run(context -> {
                    assertThat(context).hasSingleBean(ArchiveConfig.class);
                    ArchiveConfig config = context.getBean(ArchiveConfig.class);
                    assertThat(config.isVerifyChecksum()).isTrue();
                    assertThat(config.getSizeLimitForSeparatedFile()).isEqualTo(256 * 1024);
                    assertThat(config.getSizeLimitForArchive()).isEqualTo(256L * 1024 * 1024);
                    assertThat(config.getCountLimitForArchive()).isEqualTo(16 * 1024);
                    assertThat(config.getCountLimitForFileSystemFolder()).isEqualTo(512);
                    assertThat(config.getArchives()).isNotNull().isEmpty();
                });
    }

    @Test
    void bindsArchivesWithStorages() {
        Map<String, Object> source = new HashMap<>();
        source.put("context.archive.fs.verify-checksum", "false");
        source.put("context.archive.fs.size-limit-for-separated-file", "1024");
        source.put("context.archive.fs.archives[0].id", ARCHIVE_ID.toString());
        source.put("context.archive.fs.archives[0].name", "main");
        source.put("context.archive.fs.archives[0].storages[0].name", "disk1");
        source.put("context.archive.fs.archives[0].storages[0].path", "C:/archive");
        source.put("context.archive.fs.archives[0].storages[0].max-size", "1073741824");
        source.put("context.archive.fs.archives[0].storages[1].name", "disk2");
        source.put("context.archive.fs.archives[0].storages[1].path", "D:/archive");

        ArchiveConfig config = new Binder(new MapConfigurationPropertySource(source))
                .bind("context.archive.fs", Bindable.of(ArchiveConfig.class))
                .get();

        assertThat(config.isVerifyChecksum()).isFalse();
        assertThat(config.getSizeLimitForSeparatedFile()).isEqualTo(1024);
        assertThat(config.getSizeLimitForArchive()).isEqualTo(256L * 1024 * 1024);
        assertThat(config.getCountLimitForFileSystemFolder()).isEqualTo(512);

        assertThat(config.getArchives()).hasSize(1);
        ConfigArchive archive = config.getArchives().get(0);
        assertThat(archive.getId()).isEqualTo(ARCHIVE_ID);
        assertThat(archive.getName()).isEqualTo("main");

        List<Storage> storages = archive.getStorages();
        assertThat(storages).hasSize(2);
        assertThat(storages.get(0).getName()).isEqualTo("disk1");
        assertThat(storages.get(0).getPath()).isEqualTo("C:/archive");
        assertThat(storages.get(0).getMaxSize()).isEqualTo(1073741824L);
        assertThat(storages.get(1).getName()).isEqualTo("disk2");
        assertThat(storages.get(1).getPath()).isEqualTo("D:/archive");
        assertThat(storages.get(1).getMaxSize()).isNull();
    }

    @Test
    void bindsArchiveConfigAsSpringBean() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class))
                .withUserConfiguration(ArchiveConfig.class)
                .withPropertyValues(
                        "context.archive.fs.count-limit-for-archive=32",
                        "context.archive.fs.archives[0].name=ctx",
                        "context.archive.fs.archives[0].storages[0].name=st",
                        "context.archive.fs.archives[0].storages[0].path=/tmp"
                )
                .run(context -> {
                    assertThat(context).hasSingleBean(ArchiveConfig.class);
                    ArchiveConfig config = context.getBean(ArchiveConfig.class);
                    assertThat(config.getCountLimitForArchive()).isEqualTo(32);
                    assertThat(config.getArchives()).hasSize(1);
                    assertThat(config.getArchives().get(0).getName()).isEqualTo("ctx");
                    assertThat(config.getArchives().get(0).getStorages()).hasSize(1);
                    assertThat(config.getArchives().get(0).getStorages().get(0).getName()).isEqualTo("st");
                    assertThat(config.getArchives().get(0).getStorages().get(0).getPath()).isEqualTo("/tmp");
                });
    }
}
