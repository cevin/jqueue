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

    private record Entry(String token, Instant expiresAt) {
    }

    private final Map<String, Entry> locks = new ConcurrentHashMap<>();

    @Override
    public boolean isConflict(String key) {

        if (key == null || key.isBlank()) {
            return false;
        }

        Entry expiry = locks.get(key);

        if (expiry == null) {
            return false;
        }

        if (!expiry.expiresAt().isAfter(Instant.now())) {
            locks.remove(key, expiry);
            return false;
        }

        return true;

    }

    @Override
    public boolean acquire(String key, String token, Duration ttl) {

        if (key == null || key.isBlank()) {
            return true;
        }

        Instant now = Instant.now();
        Instant expiresAt = now.plus((ttl == null || ttl.isNegative() || ttl.isZero())
                ? Duration.ofMinutes(5) : ttl);

        Entry candidate = new Entry(token, expiresAt);
        return locks.compute(key, (k, current) ->
                current == null || !current.expiresAt().isAfter(now) ? candidate : current) == candidate;

    }

    @Override
    public void release(String key, String token) {
        locks.computeIfPresent(key, (k, entry) -> entry.token().equals(token) ? null : entry);
    }
}
