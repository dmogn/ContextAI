package context.archive.service.bucket;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.BucketEntity;
import context.archive.model.BucketState;
import context.archive.model.MediaEntity;
import context.archive.repository.BucketLocationRepository;
import context.archive.repository.BucketRepository;
import context.archive.service.ArchiveLockManager;
import context.archive.service.io.StorageRegistry;
import context.archive.service.io.StorageService;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
@Slf4j
public class ActiveBucketManager {

    private final ArchiveConfig archiveConfig;
    private final BucketRepository bucketRepository;
    private final BucketLocationRepository bucketLocationRepository;
    private final StorageRegistry storageRegistry;
    private final PlatformTransactionManager transactionManager;
    private final ArchiveLockManager archiveLockManager;
    private final Clock clock;
    private final TransactionTemplate transactionTemplate;
    private final ConcurrentMap<UUID, ActiveBucket> activeById = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, ActiveBucket> pendingCloseById = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, UUID> activeIdByArchive = new ConcurrentHashMap<>();
    private final ThreadLocal<IllegalStateException> completionFailure = new ThreadLocal<>();

    public ActiveBucketManager(ArchiveConfig archiveConfig, BucketRepository bucketRepository,
                               BucketLocationRepository bucketLocationRepository, StorageRegistry storageRegistry,
                               PlatformTransactionManager transactionManager, ArchiveLockManager archiveLockManager,
                               Clock clock) {
        this.archiveConfig = archiveConfig;
        this.bucketRepository = bucketRepository;
        this.bucketLocationRepository = bucketLocationRepository;
        this.storageRegistry = storageRegistry;
        this.transactionManager = transactionManager;
        this.archiveLockManager = archiveLockManager;
        this.clock = clock;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    public void clearCompletionFailure() {
        completionFailure.remove();
    }

    public IllegalStateException pollCompletionFailure() {
        IllegalStateException failure = completionFailure.get();
        completionFailure.remove();
        return failure;
    }

    public BucketEntity append(UUID archiveId, MediaEntity media, byte[] bytes) {
        ActiveBucket active = activeForArchive(archiveId);
        boolean created = false;
        if (active != null) {
            registerRollback(active, false);
            if (exceedsLimits(active.getBucket(), bytes) || !active.hasCapacity(bytes.length)) {
                log.info("Rotating ZIP bucket {} for archive {} due to size, count or capacity limit",
                        active.getBucket().getId(), archiveId);
                closeBucket(active.getBucket().getId());
                active = null;
            }
        }
        if (active == null) {
            active = create(archiveId, bytes.length);
            created = true;
            registerRollback(active, true);
        }
        try {
            active.append(media, bytes);
            save(active);
        } catch (RuntimeException e) {
            log.error("Append transaction step failed for Media {} in bucket {}", media.getId(), active.getBucket().getId(), e);
            discardAfterFailedAppend(active, created, e);
            throw e;
        }
        if (reachedLimits(active.getBucket())) {
            log.info("ZIP bucket {} reached limits after Media append", active.getBucket().getId());
            closeBucket(active.getBucket().getId());
        }
        return active.getBucket();
    }

    public void closeBucket(UUID bucketId) {
        if (bucketId == null) {
            log.trace("closeBucket called with null id; nothing to close");
            return;
        }
        ActiveBucket active = activeById.get(bucketId);
        ActiveBucket pending = pendingCloseById.get(bucketId);
        if (active != null) {
            closeWithConsistency(active.getBucket().getArchiveId(), () -> closeBucketInternal(bucketId));
        } else if (pending != null) {
            closeWithConsistency(pending.getBucket().getArchiveId(), () -> closePendingInternal(bucketId));
        }
    }

    private void closeBucketInternal(UUID bucketId) {
        ActiveBucket active = activeById.get(bucketId);
        if (active == null) {
            return;
        }
        try {
            active.close();
        } catch (RuntimeException closeFailure) {
            log.warn("Failed to close active bucket {}; persisting recoverable state", bucketId, closeFailure);
            try {
                save(active);
            } catch (RuntimeException saveFailure) {
                log.error("Failed to persist state after close error for bucket {}", bucketId, saveFailure);
                closeFailure.addSuppressed(saveFailure);
            }
            throw closeFailure;
        }
        try {
            save(active);
        } catch (RuntimeException saveFailure) {
            BucketEntity bucket = active.getBucket();
            active.restore(bucket.getMediaCount(), bucket.getSize(), active.getLastWriteAt(),
                    BucketState.ACTIVE, null);
            log.error("Failed to persist sealed state for bucket {}; restored in-memory ACTIVE state", bucketId, saveFailure);
            throw saveFailure;
        }
        activeById.remove(bucketId, active);
        activeIdByArchive.remove(active.getBucket().getArchiveId(), bucketId);
        retainForCleanup(active);
    }

    private void closePendingInternal(UUID bucketId) {
        ActiveBucket pending = pendingCloseById.get(bucketId);
        if (pending == null) {
            return;
        }
        try {
            pending.closeRemaining();
        } catch (RuntimeException closeFailure) {
            log.warn("Pending cleanup failed for bucket {}; retaining resources for retry", bucketId, closeFailure);
            try {
                saveCleanup(pending);
            } catch (RuntimeException saveFailure) {
                closeFailure.addSuppressed(saveFailure);
            }
            throw closeFailure;
        }
        saveCleanup(pending);
        pendingCloseById.remove(bucketId, pending);
        log.debug("Pending cleanup completed for bucket {}", bucketId);
    }

    private void saveCleanup(ActiveBucket pending) {
        if (bucketRepository.existsById(pending.getBucket().getId())) {
            bucketLocationRepository.saveAll(pending.getLocations());
        }
    }

    private void retainForCleanup(ActiveBucket active) {
        if (active.hasOpenStreams()) {
            pendingCloseById.put(active.getBucket().getId(), active);
            log.debug("Bucket {} retained for pending resource cleanup", active.getBucket().getId());
        } else {
            pendingCloseById.remove(active.getBucket().getId(), active);
        }
    }

    @Scheduled(fixedDelayString = "${context.archive.fs.bucket-close-check-interval:1s}")
    public void closeExpired() {
        RuntimeException failure = null;
        for (ActiveBucket candidate : new ArrayList<>(activeById.values())) {
            UUID bucketId = candidate.getBucket().getId();
            try {
                closeWithConsistency(candidate.getBucket().getArchiveId(), () -> {
                    ActiveBucket active = activeById.get(bucketId);
                    if (active != null && expired(active, LocalDateTime.now(clock))) {
                        log.info("Closing expired ZIP bucket {}", bucketId);
                        closeBucketInternal(bucketId);
                    }
                });
            } catch (RuntimeException e) {
                log.warn("Scheduled bucket close failed for bucket {}", bucketId, e);
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        for (ActiveBucket pending : new ArrayList<>(pendingCloseById.values())) {
            UUID bucketId = pending.getBucket().getId();
            try {
                closeWithConsistency(pending.getBucket().getArchiveId(), () -> closePendingInternal(bucketId));
            } catch (RuntimeException e) {
                log.warn("Scheduled pending cleanup failed for bucket {}", bucketId, e);
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            log.error("Scheduled bucket maintenance completed with failures", failure);
            throw failure;
        }
    }

    private boolean expired(ActiveBucket active, LocalDateTime now) {
        LocalDateTime idleDeadline = active.getLastWriteAt().plus(archiveConfig.getBucketIdleTimeout());
        LocalDateTime lifetimeDeadline = active.getCreatedAt().plus(archiveConfig.getBucketMaxLifetime());
        return !now.isBefore(idleDeadline) || !now.isBefore(lifetimeDeadline);
    }

    private void closeWithConsistency(UUID archiveId, Runnable action) {
        archiveLockManager.withArchiveLock(archiveId, () -> {
            transactionTemplate.executeWithoutResult(ignored -> action.run());
            return null;
        });
    }

    public boolean hasOpenStreams(UUID bucketId) {
        return activeById.containsKey(bucketId) || pendingCloseById.containsKey(bucketId);
    }

    public void closeForArchive(UUID archiveId) {
        log.debug("Closing all active and pending buckets for archive {}", archiveId);
        RuntimeException failure = null;
        UUID bucketId = activeIdByArchive.get(archiveId);
        if (bucketId != null) {
            try {
                closeBucket(bucketId);
            } catch (RuntimeException e) {
                failure = e;
            }
        }
        for (UUID pendingId : pendingCloseById.values().stream()
                .filter(pending -> pending.getBucket().getArchiveId().equals(archiveId))
                .map(pending -> pending.getBucket().getId())
                .toList()) {
            try {
                closeBucket(pendingId);
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            log.error("Cannot close all buckets for archive {}", archiveId, failure);
            throw failure;
        }
    }

    @PreDestroy
    public void closeAll() {
        log.info("Graceful shutdown: closing {} active and {} pending buckets",
                activeById.size(), pendingCloseById.size());
        RuntimeException failure = null;
        for (UUID bucketId : new ArrayList<>(activeById.keySet())) {
            try {
                closeBucket(bucketId);
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        for (UUID bucketId : new ArrayList<>(pendingCloseById.keySet())) {
            try {
                closeBucket(bucketId);
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            log.error("Graceful shutdown completed with bucket close failures", failure);
            throw failure;
        }
    }

    private ActiveBucket activeForArchive(UUID archiveId) {
        UUID bucketId = activeIdByArchive.get(archiveId);
        return bucketId == null ? null : activeById.get(bucketId);
    }

    private ActiveBucket create(UUID archiveId, long bytes) {
        ConfigArchive archive = archive(archiveId);
        int replicas = archive.isMirroringEnabled() ? 2 : 1;
        BucketEntity bucket = new BucketEntity();
        bucket.setId(UUID.randomUUID());
        bucket.setArchiveId(archiveId);
        bucket.setState(BucketState.ACTIVE);
        bucket.setMediaCount(0L);
        bucket.setSize(0L);
        bucket.setCreatedAt(LocalDateTime.now(clock));
        bucket.setLastWriteAt(bucket.getCreatedAt());
        List<StorageService> storages = storageRegistry.selectWriteStorages(archiveId, replicas,
                ZipCapacity.admissionReservation(0, bytes));
        ActiveBucket active = new ActiveBucket(bucket, storages, archiveConfig.getPathDepth(), clock);
        activeById.put(bucket.getId(), active);
        activeIdByArchive.put(archiveId, bucket.getId());
        log.info("Created active ZIP bucket {} for archive {}", bucket.getId(), archiveId);
        return active;
    }

    private void save(ActiveBucket active) {
        bucketRepository.save(active.getBucket());
        bucketLocationRepository.saveAll(active.getLocations());
    }

    private void discardAfterFailedAppend(ActiveBucket active, boolean created, RuntimeException failure) {
        log.warn("Discarding failed append state for bucket {}, created={}", active.getBucket().getId(), created);
        activeById.remove(active.getBucket().getId(), active);
        activeIdByArchive.remove(active.getBucket().getArchiveId(), active.getBucket().getId());
        try {
            active.close();
            if (created) {
                bucketLocationRepository.deleteAll(active.getLocations());
                bucketRepository.delete(active.getBucket());
            } else {
                save(active);
            }
        } catch (RuntimeException closeFailure) {
            log.error("Cannot cleanly discard failed bucket {}", active.getBucket().getId(), closeFailure);
            failure.addSuppressed(closeFailure);
        }
        retainForCleanup(active);
    }

    private boolean exceedsLimits(BucketEntity bucket, byte[] bytes) {
        return bucket.getMediaCount() >= archiveConfig.getCountLimitForArchive()
                || bucket.getSize() > archiveConfig.getSizeLimitForArchive() - bytes.length;
    }

    private boolean reachedLimits(BucketEntity bucket) {
        return bucket.getMediaCount() >= archiveConfig.getCountLimitForArchive()
                || bucket.getSize() >= archiveConfig.getSizeLimitForArchive();
    }

    private void registerRollback(ActiveBucket active, boolean created) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()
                || !TransactionSynchronizationManager.isSynchronizationActive()) {
            return;
        }
        BucketEntity bucket = active.getBucket();
        long mediaCount = bucket.getMediaCount();
        long size = bucket.getSize();
        LocalDateTime lastWriteAt = bucket.getLastWriteAt();
        BucketState state = bucket.getState();
        LocalDateTime sealedAt = bucket.getSealedAt();
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                if (status != STATUS_ROLLED_BACK) {
                    return;
                }
                log.warn("Transaction rolled back for ZIP bucket {}; reconciling in-memory and physical state", bucket.getId());
                try {
                    active.restore(mediaCount, size, lastWriteAt, state, sealedAt);
                    if (created) {
                        activeById.remove(bucket.getId(), active);
                        activeIdByArchive.remove(bucket.getArchiveId(), bucket.getId());
                        try {
                            active.close();
                        } catch (RuntimeException e) {
                            log.error("Cannot close rolled-back bucket {}; orphan ZIP requires recovery", bucket.getId(), e);
                            throw new IllegalStateException("Cannot close rolled-back bucket " + bucket.getId()
                                    + "; its orphan ZIP requires recovery", e);
                        } finally {
                            retainForCleanup(active);
                        }
                    } else {
                        if (!activeById.containsKey(bucket.getId())) {
                            if (active.hasSealedReplica()) {
                                bucket.setState(BucketState.SEALED);
                                bucket.setSealedAt(LocalDateTime.now(clock));
                            } else {
                                bucket.setState(BucketState.ACTIVE);
                                bucket.setSealedAt(null);
                            }
                            retainForCleanup(active);
                        }
                        reconcileAfterRollback(active);
                    }
                } catch (IllegalStateException e) {
                    log.error("Rollback reconciliation failed for bucket {}", bucket.getId(), e);
                    captureCompletionFailure(e);
                }
            }
        });
    }

    private void captureCompletionFailure(IllegalStateException failure) {
        IllegalStateException first = completionFailure.get();
        if (first == null) {
            completionFailure.set(failure);
        } else if (first != failure) {
            first.addSuppressed(failure);
        }
    }

    private void reconcileAfterRollback(ActiveBucket active) {
        UUID bucketId = active.getBucket().getId();
        try {
            TransactionTemplate transaction = new TransactionTemplate(transactionManager);
            transaction.setPropagationBehavior(TransactionTemplate.PROPAGATION_REQUIRES_NEW);
            transaction.executeWithoutResult(ignored -> save(active));
        } catch (RuntimeException e) {
            log.error("Cannot reconcile bucket {} after rollback; physical and database states may differ", bucketId, e);
            throw new IllegalStateException("Cannot reconcile bucket " + bucketId
                    + " after rollback; physical and database states may differ", e);
        }
    }

    private ConfigArchive archive(UUID archiveId) {
        return archiveConfig.getArchives().stream()
                .filter(candidate -> candidate.getId().equals(archiveId))
                .findFirst()
                .orElseThrow(() -> {
                    log.warn("Archive {} is not configured for ZIP bucket operation", archiveId);
                    return new IllegalArgumentException("Archive is not configured: " + archiveId);
                });
    }
}
