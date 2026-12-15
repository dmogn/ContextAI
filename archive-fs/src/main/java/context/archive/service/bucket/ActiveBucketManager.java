package context.archive.service.bucket;

import context.archive.config.ArchiveConfig;
import context.archive.config.ConfigArchive;
import context.archive.model.BucketEntity;
import context.archive.model.BucketState;
import context.archive.model.MediaEntity;
import context.archive.repository.BucketLocationRepository;
import context.archive.repository.BucketRepository;
import context.archive.service.io.StorageRegistry;
import context.archive.service.io.StorageService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
@RequiredArgsConstructor
public class ActiveBucketManager {

    private final ArchiveConfig archiveConfig;
    private final BucketRepository bucketRepository;
    private final BucketLocationRepository bucketLocationRepository;
    private final StorageRegistry storageRegistry;
    private final PlatformTransactionManager transactionManager;
    private final ConcurrentMap<UUID, ActiveBucket> activeById = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, UUID> activeIdByArchive = new ConcurrentHashMap<>();
    private final ThreadLocal<IllegalStateException> completionFailure = new ThreadLocal<>();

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
            discardAfterFailedAppend(active, created, e);
            throw e;
        }
        if (reachedLimits(active.getBucket())) {
            closeBucket(active.getBucket().getId());
        }
        return active.getBucket();
    }

    public void closeBucket(UUID bucketId) {
        if (bucketId == null) {
            return;
        }
        ActiveBucket active = activeById.remove(bucketId);
        if (active == null) {
            return;
        }
        activeIdByArchive.remove(active.getBucket().getArchiveId(), bucketId);
        try {
            active.close();
        } finally {
            save(active);
        }
    }

    public void closeForArchive(UUID archiveId) {
        UUID bucketId = activeIdByArchive.get(archiveId);
        if (bucketId != null) {
            closeBucket(bucketId);
        }
    }

    public void closeAll() {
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
        if (failure != null) {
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
        bucket.setCreatedAt(LocalDateTime.now());
        bucket.setLastWriteAt(bucket.getCreatedAt());
        List<StorageService> storages = storageRegistry.selectWriteStorages(archiveId, replicas, bytes);
        ActiveBucket active = new ActiveBucket(bucket, storages, archiveConfig.getPathDepth());
        activeById.put(bucket.getId(), active);
        activeIdByArchive.put(archiveId, bucket.getId());
        return active;
    }

    private void save(ActiveBucket active) {
        bucketRepository.save(active.getBucket());
        bucketLocationRepository.saveAll(active.getLocations());
    }

    private void discardAfterFailedAppend(ActiveBucket active, boolean created, RuntimeException failure) {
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
            failure.addSuppressed(closeFailure);
        }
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
                try {
                    active.restore(mediaCount, size, lastWriteAt, state, sealedAt);
                    if (created) {
                        activeById.remove(bucket.getId(), active);
                        activeIdByArchive.remove(bucket.getArchiveId(), bucket.getId());
                        try {
                            active.close();
                        } catch (RuntimeException e) {
                            throw new IllegalStateException("Cannot close rolled-back bucket " + bucket.getId()
                                    + "; its orphan ZIP requires recovery", e);
                        }
                    } else {
                        if (!activeById.containsKey(bucket.getId())) {
                            bucket.setState(BucketState.SEALED);
                            bucket.setSealedAt(LocalDateTime.now());
                        }
                        reconcileAfterRollback(active);
                    }
                } catch (IllegalStateException e) {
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
            throw new IllegalStateException("Cannot reconcile bucket " + bucketId
                    + " after rollback; physical and database states may differ", e);
        }
    }

    private ConfigArchive archive(UUID archiveId) {
        return archiveConfig.getArchives().stream()
                .filter(candidate -> candidate.getId().equals(archiveId))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Archive is not configured: " + archiveId));
    }
}
