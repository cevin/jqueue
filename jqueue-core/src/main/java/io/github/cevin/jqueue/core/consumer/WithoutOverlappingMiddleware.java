package io.github.cevin.jqueue.core.consumer;

import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.lock.JobLockProvider;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

/**
 * Laravel-style {@code WithoutOverlapping} job middleware.
 * Ensures only one job with the same lock key runs concurrently; overlapping jobs are
 * either released back with a retry delay or silently skipped/deleted.
 */
public class WithoutOverlappingMiddleware implements JobMiddleware {

    private final JobLockProvider lockProvider;
    private final Function<JobContext, String> keyExtractor;
    private final Duration lockTtl;
    private final Duration releaseDelay;
    private final boolean skipWhenLocked;

    public WithoutOverlappingMiddleware(JobLockProvider lockProvider,
                                        Function<JobContext, String> keyExtractor,
                                        Duration lockTtl,
                                        Duration releaseDelay,
                                        boolean skipWhenLocked) {

        this.lockProvider = Objects.requireNonNull(lockProvider, "lockProvider must not be null");
        this.keyExtractor = Objects.requireNonNull(keyExtractor, "keyExtractor must not be null");
        this.lockTtl = (lockTtl == null || lockTtl.isNegative() || lockTtl.isZero())
                ? Duration.ofMinutes(5) : lockTtl;
        this.releaseDelay = (releaseDelay == null || releaseDelay.isNegative())
                ? Duration.ofSeconds(5) : releaseDelay;
        this.skipWhenLocked = skipWhenLocked;

    }

    public static WithoutOverlappingMiddleware releaseOnConflict(JobLockProvider lockProvider,
                                                                   Function<JobContext, String> keyExtractor,
                                                                   Duration lockTtl,
                                                                   Duration releaseDelay) {
        return new WithoutOverlappingMiddleware(lockProvider, keyExtractor, lockTtl, releaseDelay, false);
    }

    public static WithoutOverlappingMiddleware skipOnConflict(JobLockProvider lockProvider,
                                                                Function<JobContext, String> keyExtractor,
                                                                Duration lockTtl) {
        return new WithoutOverlappingMiddleware(lockProvider, keyExtractor, lockTtl, Duration.ZERO, true);
    }

    @Override
    public void handle(Object payload, JobContext context, Next next) throws Exception {

        String key = "overlap:" + keyExtractor.apply(context);
        String token = UUID.randomUUID().toString();

        if (!lockProvider.acquire(key, token, lockTtl)) {
            if (skipWhenLocked) {
                context.delete();
            } else {
                context.release(releaseDelay);
            }

            return;
        }

        try {
            next.proceed();
        } finally {
            lockProvider.release(key, token);
        }

    }
}
