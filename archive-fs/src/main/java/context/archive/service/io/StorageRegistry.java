package context.archive.service.io;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@Slf4j
public class StorageRegistry {

    private final Map<UUID, List<StorageService>> storages;

    private final AtomicInteger roundRobin = new AtomicInteger();

    public StorageRegistry(ArchiveConfig archiveConfig) {
        Map<UUID, List<StorageService>> configuredStorages = new LinkedHashMap<>();
        for (ConfigArchive archive : archiveConfig.getArchives()) {
            List<StorageService> archiveStorages = archive.getStorages().stream()
                    .map(storage -> new StorageService(storage, archiveConfig.getPathDepth()))
                    .toList();
            configuredStorages.put(archive.getId(), archiveStorages);
            log.info("Initialized StorageRegistry for archive {}: {} storages, mirroring={}",
                    archive.getId(), archiveStorages.size(), archive.isMirroringEnabled());
        }
        storages = Collections.unmodifiableMap(configuredStorages);
    }

    public StorageService storage(UUID archiveId, String storageName) {
        return archiveStorages(archiveId).stream()
                .filter(storage -> Objects.equals(storage.getStorage().getName(), storageName))
                .findFirst()
                .orElseThrow(() -> {
                    log.warn("Storage {} is not configured for archive {}", storageName, archiveId);
                    return new IllegalArgumentException("Storage " + storageName
                            + " is not configured for archive " + archiveId);
                });
    }

    public List<StorageService> selectWriteStorages(UUID archiveId, int replicas, long bytes) {
        if (replicas <= 0) {
            log.warn("Rejecting non-positive replica count {} for archive {}", replicas, archiveId);
            throw new IllegalArgumentException("replicas must be positive");
        }
        if (bytes < 0) {
            log.warn("Rejecting negative byte count {} for archive {}", bytes, archiveId);
            throw new IllegalArgumentException("bytes must not be negative");
        }
        List<CapacityCandidate> candidates = new ArrayList<>();
        List<RuntimeException> probeFailures = new ArrayList<>();
        for (StorageService storage : archiveStorages(archiveId)) {
            try {
                long remainingCapacity = storage.remainingCapacity();
                if (remainingCapacity >= bytes) {
                    candidates.add(new CapacityCandidate(storage, remainingCapacity));
                } else {
                    log.debug("Storage {} has insufficient remaining capacity for archive {}: remaining={}, required={}",
                            storage.getStorage().getName(), archiveId, remainingCapacity, bytes);
                }
            } catch (RuntimeException e) {
                probeFailures.add(e);
                log.warn("Cannot calculate remaining capacity of storage {} for archive {}; skipping write candidate",
                        storage.getStorage().getName(), archiveId, e);
            }
        }
        if (candidates.isEmpty()) {
            IllegalStateException failure = new IllegalStateException("No storage with enough capacity for archive "
                    + archiveId + "; capacity probe failures: " + probeFailures.stream()
                    .map(e -> e.getMessage()).toList());
            probeFailures.forEach(failure::addSuppressed);
            log.error("No storage can accept {} bytes for archive {}", bytes, archiveId, failure);
            throw failure;
        }

        candidates.sort(Comparator.comparingLong(CapacityCandidate::remainingCapacity).reversed());
        rotateEqualCapacityGroups(candidates, roundRobin.getAndUpdate(
                current -> current == Integer.MAX_VALUE ? 0 : current + 1));
        List<StorageService> selected = candidates.stream()
                .limit(Math.min(replicas, candidates.size()))
                .map(CapacityCandidate::storage)
                .toList();
        log.debug("Selected write storages for archive {} (replicas={}, bytes={}): {}", archiveId, replicas, bytes,
                selected.stream().map(storage -> storage.getStorage().getName()).toList());
        return selected;
    }

    private List<StorageService> archiveStorages(UUID archiveId) {
        List<StorageService> archiveStorages = storages.get(archiveId);
        if (archiveStorages == null) {
            log.warn("Archive {} is not configured in StorageRegistry", archiveId);
            throw new IllegalArgumentException("Archive is not configured: " + archiveId);
        }
        return archiveStorages;
    }

    private static void rotateEqualCapacityGroups(List<CapacityCandidate> candidates, int rotation) {
        int groupStart = 0;
        while (groupStart < candidates.size()) {
            int groupEnd = groupStart + 1;
            long capacity = candidates.get(groupStart).remainingCapacity();
            while (groupEnd < candidates.size() && candidates.get(groupEnd).remainingCapacity() == capacity) {
                groupEnd++;
            }
            int groupSize = groupEnd - groupStart;
            Collections.rotate(candidates.subList(groupStart, groupEnd), -Math.floorMod(rotation, groupSize));
            groupStart = groupEnd;
        }
    }

    private record CapacityCandidate(StorageService storage, long remainingCapacity) {
    }
}
