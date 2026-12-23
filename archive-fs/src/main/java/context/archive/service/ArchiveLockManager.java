package context.archive.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

@Component
@Slf4j
public class ArchiveLockManager {

    private final ConcurrentMap<UUID, ArchiveLock> locks = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, ConcurrentMap<Thread, Integer>> iteratorOwners = new ConcurrentHashMap<>();

    public <T> T withArchiveLock(UUID archiveId, Supplier<T> action) {
        Objects.requireNonNull(action, "action");
        try (ArchiveLockHandle ignored = lockArchive(archiveId)) {
            return action.get();
        } catch (RuntimeException | Error e) {
            log.debug("Operation under archive lock failed for archive {}", archiveId, e);
            throw e;
        }
    }

    public ArchiveLockHandle lockArchive(UUID archiveId) {
        return lockArchive(archiveId, false);
    }

    public ArchiveLockHandle lockArchiveForIterator(UUID archiveId) {
        return lockArchive(archiveId, true);
    }

    public void rejectIfIteratorOwnedByCurrentThread(UUID archiveId) {
        Objects.requireNonNull(archiveId, "archiveId");
        ConcurrentMap<Thread, Integer> owners = iteratorOwners.get(archiveId);
        if (owners != null && owners.containsKey(Thread.currentThread())) {
            log.warn("Rejecting maintenance for archive {}: current thread owns an open iterator", archiveId);
            throw new IllegalStateException("Maintenance cannot run for archive " + archiveId
                    + " while the current thread owns an open bucket iterator; close the iterator first");
        }
    }

    private ArchiveLockHandle lockArchive(UUID archiveId, boolean iterator) {
        Objects.requireNonNull(archiveId, "archiveId");
        log.trace("Acquiring archive lock for archive {}, iterator={}", archiveId, iterator);
        ArchiveLock lock = acquire(archiveId);
        lock.mutex.lock();
        if (iterator) {
            iteratorOwners.computeIfAbsent(archiveId, ignored -> new ConcurrentHashMap<>())
                    .merge(Thread.currentThread(), 1, Integer::sum);
        }
        log.trace("Acquired archive lock for archive {}, iterator={}", archiveId, iterator);
        return new ArchiveLockHandle(archiveId, lock, iterator);
    }

    private void releaseIterator(UUID archiveId) {
        Thread owner = Thread.currentThread();
        iteratorOwners.computeIfPresent(archiveId, (ignored, owners) -> {
            owners.computeIfPresent(owner, (thread, count) -> count == 1 ? null : count - 1);
            return owners.isEmpty() ? null : owners;
        });
    }

    private ArchiveLock acquire(UUID archiveId) {
        return locks.compute(archiveId, (id, existing) -> {
            ArchiveLock lock = existing == null ? new ArchiveLock() : existing;
            lock.users++;
            return lock;
        });
    }

    private void release(UUID archiveId, ArchiveLock lock) {
        locks.computeIfPresent(archiveId, (id, current) -> {
            if (current != lock) {
                return current;
            }
            current.users--;
            return current.users == 0 ? null : current;
        });
    }

    public final class ArchiveLockHandle implements AutoCloseable {

        private final UUID archiveId;
        private final ArchiveLock lock;
        private final boolean iterator;
        private boolean closed;

        private ArchiveLockHandle(UUID archiveId, ArchiveLock lock, boolean iterator) {
            this.archiveId = archiveId;
            this.lock = lock;
            this.iterator = iterator;
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                log.trace("Releasing archive lock for archive {}, iterator={}", archiveId, iterator);
                if (iterator) {
                    releaseIterator(archiveId);
                }
                lock.mutex.unlock();
                release(archiveId, lock);
            }
        }
    }

    private static final class ArchiveLock {

        private final ReentrantLock mutex = new ReentrantLock();

        private int users;
    }
}
