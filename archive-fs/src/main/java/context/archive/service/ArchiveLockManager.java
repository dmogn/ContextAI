package context.archive.service;

import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Supplier;

@Component
public class ArchiveLockManager {

    private final ConcurrentMap<UUID, ArchiveLock> locks = new ConcurrentHashMap<>();

    public <T> T withArchiveLock(UUID archiveId, Supplier<T> action) {
        Objects.requireNonNull(archiveId, "archiveId");
        Objects.requireNonNull(action, "action");
        ArchiveLock lock = acquire(archiveId);
        try {
            synchronized (lock.monitor) {
                return action.get();
            }
        } finally {
            release(archiveId, lock);
        }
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

    private static final class ArchiveLock {

        private final Object monitor = new Object();

        private int users;
    }
}
