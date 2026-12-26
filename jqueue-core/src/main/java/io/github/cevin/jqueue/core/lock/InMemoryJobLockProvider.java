package io.github.cevin.jqueue.core.lock;

import io.github.cevin.jqueue.core.QueueManager;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe in-memory {@link JobLockProvider} with TTL expiration.
 * Replace with a Redis/DB implementation via {@link QueueManager#setJobLockProvider(JobLockProvider)}
 * for distributed uniqueness across multiple instances.
 */
public class InMemoryJobLockProvider implements JobLockProvider {

    private final Map<String, Instant> locks = new ConcurrentHashMap<>();

    @Override
    public boolean isConflict(String key) {

        if (key == null || key.isBlank()) {
            return false;
        }

        Instant expiry = locks.get(key);

        if (expiry == null) {
            return false;
        }

        if (!expiry.isAfter(Instant.now())) {
            locks.remove(key, expiry);
            return false;
        }

        return true;

    }

    @Override
    public boolean acquire(String key, Duration ttl) {

        if (key == null || key.isBlank()) {
            return true;
        }

        Instant now = Instant.now();
        Instant expiresAt = now.plus((ttl == null || ttl.isNegative() || ttl.isZero())
                ? Duration.ofMinutes(5) : ttl);

        boolean[] acquired = {false};
        locks.compute(key, (k, currentExpiry) -> {
            if (currentExpiry == null || !currentExpiry.isAfter(now)) {
                acquired[0] = true;
                return expiresAt;
            }

            return currentExpiry;
        });
        return acquired[0];

    }

    @Override
    public void release(String key) {

        if (key != null) {
            locks.remove(key);
        }

    }
}
