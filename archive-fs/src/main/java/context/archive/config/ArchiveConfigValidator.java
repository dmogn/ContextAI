package context.archive.config;

import context.archive.model.Storage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class ArchiveConfigValidator implements InitializingBean {

    private final ArchiveConfig config;

    @Override
    public void afterPropertiesSet() {
        validate(config);
        log.info("Archive FS configuration validated: {} archives", config.getArchives().size());
    }

    public void validate(ArchiveConfig config) {
        try {
            validateConfiguration(config);
        } catch (IllegalArgumentException e) {
            log.warn("Invalid archive configuration: {}", e.getMessage());
            throw e;
        }
    }

    private void validateConfiguration(ArchiveConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }

        validateNonNegative(config.getSizeLimitForInlineText(), "size-limit-for-inline-text");
        validateNonNegative(config.getSizeLimitForSeparatedFile(), "size-limit-for-separated-file");
        validateNonNegative(config.getSizeLimitForArchive(), "size-limit-for-archive");
        if (config.getSizeLimitForInlineText() > config.getSizeLimitForSeparatedFile()) {
            throw new IllegalArgumentException(
                    "size-limit-for-inline-text must not exceed size-limit-for-separated-file");
        }
        if (config.getSizeLimitForSeparatedFile() > config.getSizeLimitForArchive()) {
            throw new IllegalArgumentException(
                    "size-limit-for-separated-file must not exceed size-limit-for-archive");
        }
        if (config.getCountLimitForArchive() <= 0) {
            throw new IllegalArgumentException("count-limit-for-archive must be positive");
        }
        if (config.getPathDepth() < 0 || config.getPathDepth() > 15) {
            throw new IllegalArgumentException("path-depth must be between 0 and 15");
        }
        validatePositive(config.getBucketIdleTimeout(), "bucket-idle-timeout");
        validatePositive(config.getBucketMaxLifetime(), "bucket-max-lifetime");
        if (!(config.getRebalanceTargetFillRatio() > 0 && config.getRebalanceTargetFillRatio() < 1)) {
            throw new IllegalArgumentException("rebalance-target-fill-ratio must be between 0 and 1 exclusively");
        }

        validateArchives(config.getArchives());
    }

    private void validateArchives(List<ConfigArchive> archives) {
        if (archives == null) {
            throw new IllegalArgumentException("archives must not be null");
        }

        Set<UUID> archiveIds = new HashSet<>();
        Set<String> archiveNames = new HashSet<>();
        List<StorageRoot> storageRoots = new ArrayList<>();
        for (ConfigArchive archive : archives) {
            if (archive == null) {
                throw new IllegalArgumentException("archives must not contain null");
            }
            if (archive.getId() == null) {
                throw new IllegalArgumentException("archives.id must not be null");
            }
            if (!archiveIds.add(archive.getId())) {
                throw new IllegalArgumentException("archives.id must be unique: " + archive.getId());
            }
            if (archive.getName() == null || archive.getName().isBlank()) {
                throw new IllegalArgumentException("archives.name must not be blank");
            }
            if (!archiveNames.add(archive.getName())) {
                throw new IllegalArgumentException("archives.name must be unique: " + archive.getName());
            }
            validateStorages(archive);
            for (Storage storage : archive.getStorages()) {
                StorageRoot candidate = new StorageRoot(archive.getId(), storage.getName(),
                        normalizePath(storage.getPath()));
                for (StorageRoot existing : storageRoots) {
                    if (candidate.path().equals(existing.path())
                            || candidate.path().startsWith(existing.path())
                            || existing.path().startsWith(candidate.path())) {
                        throw new IllegalArgumentException("storages.path roots must not be equal or nested: "
                                + existing + " and " + candidate);
                    }
                }
                storageRoots.add(candidate);
            }
        }
    }

    private void validateStorages(ConfigArchive archive) {
        List<Storage> storages = archive.getStorages();
        if (storages == null || storages.isEmpty()) {
            throw new IllegalArgumentException("storages must contain at least one storage");
        }
        if (archive.isMirroringEnabled() && storages.size() < 2) {
            throw new IllegalArgumentException("mirroring-enabled requires at least two storages");
        }

        Set<String> storageNames = new HashSet<>();
        Set<Path> storagePaths = new HashSet<>();
        for (Storage storage : storages) {
            if (storage == null) {
                throw new IllegalArgumentException("storages must not contain null");
            }
            if (storage.getName() == null || storage.getName().isBlank()) {
                throw new IllegalArgumentException("storages.name must not be blank");
            }
            if (!storageNames.add(storage.getName())) {
                throw new IllegalArgumentException("storages.name must be unique within an archive: "
                        + storage.getName());
            }
            Path normalizedPath = normalizePath(storage.getPath());
            if (!storagePaths.add(normalizedPath)) {
                throw new IllegalArgumentException("storages.path must be unique within an archive: "
                        + normalizedPath);
            }
            if (storage.getMaxSize() != null && storage.getMaxSize() < 0) {
                throw new IllegalArgumentException("storages.max-size must not be negative");
            }
        }
    }

    private Path normalizePath(String path) {
        if (path == null || path.isBlank()) {
            throw new IllegalArgumentException("storages.path must not be blank");
        }
        try {
            Path normalized = Path.of(path).toAbsolutePath().normalize();
            Path existingAncestor = normalized;
            Path nonexistentSuffix = Path.of("");
            while (existingAncestor != null && !Files.exists(existingAncestor)) {
                Path name = existingAncestor.getFileName();
                if (name == null) {
                    break;
                }
                nonexistentSuffix = name.resolve(nonexistentSuffix);
                existingAncestor = existingAncestor.getParent();
            }
            if (existingAncestor == null) {
                return normalized;
            }
            try {
                return existingAncestor.toRealPath().resolve(nonexistentSuffix).normalize();
            } catch (IOException exception) {
                log.debug("Cannot resolve real storage root {} via ancestor {}; using normalized path",
                        normalized, existingAncestor, exception);
                return normalized;
            }
        } catch (InvalidPathException exception) {
            throw new IllegalArgumentException("storages.path must be valid: " + path, exception);
        }
    }

    private record StorageRoot(UUID archiveId, String storageName, Path path) {
    }

    private void validateNonNegative(long value, String parameter) {
        if (value < 0) {
            throw new IllegalArgumentException(parameter + " must not be negative");
        }
    }

    private void validatePositive(Duration value, String parameter) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(parameter + " must be positive");
        }
    }
}
