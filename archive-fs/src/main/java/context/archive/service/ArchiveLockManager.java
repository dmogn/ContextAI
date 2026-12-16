package context.archive.service;

import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

@Component
public class ArchiveLockManager {

    private final ConcurrentMap<UUID, ArchiveLock> locks = new ConcurrentHashMap<>();

    public <T> T withArchiveLock(UUID archiveId, Supplier<T> action) {
        Objects.requireNonNull(action, "action");
        try (ArchiveLockHandle ignored = lockArchive(archiveId)) {
            return action.get();
        }
    }

    public ArchiveLockHandle lockArchive(UUID archiveId) {
        Objects.requireNonNull(archiveId, "archiveId");
        ArchiveLock lock = acquire(archiveId);
        lock.mutex.lock();
        return new ArchiveLockHandle(archiveId, lock);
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
        private boolean closed;

        private ArchiveLockHandle(UUID archiveId, ArchiveLock lock) {
            this.archiveId = archiveId;
            this.lock = lock;
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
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
