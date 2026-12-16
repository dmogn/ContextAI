package context.archive.config;

import context.archive.model.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.junit.jupiter.api.Assumptions.abort;

class ArchiveConfigTest {

    private static final UUID ARCHIVE_ID = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private static final UUID SECOND_ARCHIVE_ID = UUID.fromString("66666666-7777-8888-9999-000000000000");

    private final ArchiveConfigValidator validator = new ArchiveConfigValidator(new ArchiveConfig());

    @Test
    void bindsDefaultsWhenNoPropertiesConfigured() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class))
                .withUserConfiguration(ArchiveConfig.class)
                .run(context -> {
                    assertThat(context).hasSingleBean(ArchiveConfig.class);
                    ArchiveConfig config = context.getBean(ArchiveConfig.class);
                    assertThat(config.isVerifyChecksum()).isTrue();
                    assertThat(config.getSizeLimitForInlineText()).isEqualTo(64 * 1024);
                    assertThat(config.getSizeLimitForSeparatedFile()).isEqualTo(256 * 1024);
                    assertThat(config.getSizeLimitForArchive()).isEqualTo(256L * 1024 * 1024);
                    assertThat(config.getCountLimitForArchive()).isEqualTo(16 * 1024);
                    assertThat(config.getPathDepth()).isEqualTo(2);
                    assertThat(config.getBucketIdleTimeout()).isEqualTo(Duration.ofSeconds(60));
                    assertThat(config.getBucketMaxLifetime()).isEqualTo(Duration.ofMinutes(15));
                    assertThat(config.getRebalanceTargetFillRatio()).isEqualTo(0.8);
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
        source.put("context.archive.fs.archives[0].mirroring-enabled", "true");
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

        assertThat(config.getArchives()).hasSize(1);
        ConfigArchive archive = config.getArchives().get(0);
        assertThat(archive.getId()).isEqualTo(ARCHIVE_ID);
        assertThat(archive.getName()).isEqualTo("main");
        assertThat(archive.isMirroringEnabled()).isTrue();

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

    @Test
    void acceptsValidConfiguration() {
        assertThatCode(() -> validator.validate(validConfig())).doesNotThrowAnyException();
    }

    @Test
    void validatesInjectedConfigurationAfterPropertiesSet() {
        ArchiveConfig config = validConfig();
        config.setPathDepth(16);
        ArchiveConfigValidator initializingValidator = new ArchiveConfigValidator(config);

        assertThatIllegalArgumentException()
                .isThrownBy(initializingValidator::afterPropertiesSet)
                .withMessageContaining("path-depth");
    }

    @Test
    void rejectsDuplicateArchiveIds() {
        ArchiveConfig config = validConfig();
        ConfigArchive duplicate = archive(SECOND_ARCHIVE_ID, "second");
        duplicate.setId(ARCHIVE_ID);
        config.getArchives().add(duplicate);

        assertInvalid(config, "archives.id");
    }

    @Test
    void rejectsDuplicateArchiveNames() {
        ArchiveConfig config = validConfig();
        config.getArchives().add(archive(SECOND_ARCHIVE_ID, "main"));

        assertInvalid(config, "archives.name");
    }

    @Test
    void rejectsMissingArchiveIdAndName() {
        ArchiveConfig config = validConfig();
        config.getArchives().get(0).setId(null);
        assertInvalid(config, "archives.id");

        config = validConfig();
        config.getArchives().get(0).setName(" ");
        assertInvalid(config, "archives.name");
    }

    @Test
    void rejectsDuplicateStorageNamesWithinArchive() {
        ArchiveConfig config = validConfig();
        ConfigArchive archive = config.getArchives().get(0);
        archive.getStorages().add(storage("disk1", "/data/archive-2"));

        assertInvalid(config, "storages.name");
    }

    @Test
    void rejectsDuplicateNormalizedStoragePathsWithinArchive() {
        ArchiveConfig config = validConfig();
        ConfigArchive archive = config.getArchives().get(0);
        archive.getStorages().add(storage("disk2", "/data/other/../archive-1"));

        assertInvalid(config, "storages.path");
    }

    @Test
    void rejectsSameStorageRootInDifferentArchives() {
        ArchiveConfig config = validConfig();
        config.getArchives().add(archive(SECOND_ARCHIVE_ID, "second"));

        assertInvalid(config, "roots must not be equal or nested");
    }

    @Test
    void rejectsNestedStorageRootInDifferentArchives() {
        ArchiveConfig config = validConfig();
        ConfigArchive second = archive(SECOND_ARCHIVE_ID, "second");
        second.getStorages().get(0).setPath("/data/archive-1/nested");
        config.getArchives().add(second);

        assertInvalid(config, "roots must not be equal or nested");
    }

    @Test
    void rejectsNestedStorageRootWithinSameArchive() {
        ArchiveConfig config = validConfig();
        config.getArchives().get(0).getStorages().add(storage("disk2", "/data/archive-1/nested"));

        assertInvalid(config, "roots must not be equal or nested");
    }

    @Test
    void rejectsExistingSymlinkAliasRoot(@TempDir Path root) throws IOException {
        Path real = Files.createDirectories(root.resolve("real"));
        Path alias = root.resolve("alias");
        createSymbolicLinkOrAbort(alias, real);

        assertInvalid(configWithRoots(real, alias), "roots must not be equal or nested");
    }

    @Test
    void rejectsNonexistingChildBelowSymlinkAlias(@TempDir Path root) throws IOException {
        Path real = Files.createDirectories(root.resolve("real"));
        Path alias = root.resolve("alias");
        createSymbolicLinkOrAbort(alias, real);

        assertInvalid(configWithRoots(real, alias.resolve("child")), "roots must not be equal or nested");
    }

    @Test
    void allowsSameStorageNameWithDisjointRootsInDifferentArchives() {
        ArchiveConfig config = validConfig();
        ConfigArchive second = archive(SECOND_ARCHIVE_ID, "second");
        second.getStorages().get(0).setPath("/data/archive-2");
        config.getArchives().add(second);

        assertThatCode(() -> validator.validate(config)).doesNotThrowAnyException();
    }

    @Test
    void rejectsArchiveWithoutStorage() {
        ArchiveConfig config = validConfig();
        config.getArchives().get(0).getStorages().clear();

        assertInvalid(config, "storages");
    }

    @Test
    void rejectsMirroringArchiveWithSingleStorage() {
        ArchiveConfig config = validConfig();
        config.getArchives().get(0).setMirroringEnabled(true);

        assertInvalid(config, "mirroring-enabled");
    }

    @Test
    void rejectsPathDepthOutsideSupportedRange() {
        ArchiveConfig config = validConfig();
        config.setPathDepth(16);
        assertInvalid(config, "path-depth");

        config.setPathDepth(-1);
        assertInvalid(config, "path-depth");
    }

    @Test
    void rejectsZeroTimeouts() {
        ArchiveConfig config = validConfig();
        config.setBucketIdleTimeout(Duration.ZERO);
        assertInvalid(config, "bucket-idle-timeout");

        config = validConfig();
        config.setBucketMaxLifetime(Duration.ZERO);
        assertInvalid(config, "bucket-max-lifetime");
    }

    @Test
    void rejectsInvalidSizeLimitOrder() {
        ArchiveConfig config = validConfig();
        config.setSizeLimitForInlineText(config.getSizeLimitForSeparatedFile() + 1);
        assertInvalid(config, "size-limit-for-inline-text");

        config = validConfig();
        config.setSizeLimitForSeparatedFile(config.getSizeLimitForArchive() + 1);
        assertInvalid(config, "size-limit-for-separated-file");
    }

    @Test
    void rejectsNegativeThresholdsAndNonPositiveBucketLimit() {
        ArchiveConfig config = validConfig();
        config.setSizeLimitForInlineText(-1);
        assertInvalid(config, "size-limit-for-inline-text");

        config = validConfig();
        config.setSizeLimitForSeparatedFile(-1);
        assertInvalid(config, "size-limit-for-separated-file");

        config = validConfig();
        config.setSizeLimitForArchive(-1);
        assertInvalid(config, "size-limit-for-archive");

        config = validConfig();
        config.getArchives().get(0).getStorages().get(0).setMaxSize(-1L);
        assertInvalid(config, "max-size");

        config = validConfig();
        config.setCountLimitForArchive(0);
        assertInvalid(config, "count-limit-for-archive");
    }

    @Test
    void rejectsFillRatioOutsideOpenUnitInterval() {
        ArchiveConfig config = validConfig();
        config.setRebalanceTargetFillRatio(0);
        assertInvalid(config, "rebalance-target-fill-ratio");

        config.setRebalanceTargetFillRatio(1);
        assertInvalid(config, "rebalance-target-fill-ratio");
    }

    private void assertInvalid(ArchiveConfig config, String parameter) {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> validator.validate(config))
                .withMessageContaining(parameter);
    }

    private ArchiveConfig configWithRoots(Path first, Path second) {
        ArchiveConfig config = validConfig();
        config.getArchives().get(0).getStorages().get(0).setPath(first.toString());
        ConfigArchive other = archive(SECOND_ARCHIVE_ID, "second");
        other.getStorages().get(0).setPath(second.toString());
        config.getArchives().add(other);
        return config;
    }

    private void createSymbolicLinkOrAbort(Path link, Path target) {
        try {
            Files.createSymbolicLink(link, target);
        } catch (UnsupportedOperationException | IOException | SecurityException e) {
            abort("Symbolic links are unavailable: " + e.getMessage());
        }
    }

    private ArchiveConfig validConfig() {
        ArchiveConfig config = new ArchiveConfig();
        config.getArchives().add(archive(ARCHIVE_ID, "main"));
        return config;
    }

    private ConfigArchive archive(UUID id, String name) {
        ConfigArchive archive = new ConfigArchive();
        archive.setId(id);
        archive.setName(name);
        archive.getStorages().add(storage("disk1", "/data/archive-1"));
        return archive;
    }

    private Storage storage(String name, String path) {
        return new Storage(name, path, null);
    }
}
