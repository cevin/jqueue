package io.github.cevin.jqueue.core.lock;

import java.time.Duration;

/**
 * Lock contract used by unique job dispatch ({@code ShouldBeUnique}) and
 * {@link WithoutOverlappingMiddleware}.
 */
public interface JobLockProvider {

    /**
     * Returns {@code true} if the lock key is currently held (conflict exists).
     */
    boolean isConflict(String key);

    /**
     * Attempts to acquire an exclusive lock for the given key and TTL.
     *
     * @return true if acquired, false if already held
     */
    boolean acquire(String key, String token, Duration ttl);

    /**
     * Release only when the supplied ownership token still matches.
     */
    void release(String key, String token);
}
