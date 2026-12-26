package io.github.cevin.jqueue.core.delay;

import java.util.List;

/**
 * Pluggable persistence adapter for delayed jobs, used by brokers without native
 * arbitrary-delay delivery (such as Kafka) or custom delayed-job pipelines.
 * <p>
 * All timestamps use Unix epoch <strong>seconds</strong>.
 */
public interface DelayedJobStore extends AutoCloseable {

    /**
     * Stores a serialized delayed job envelope to become eligible at {@code availableAtEpochSeconds}.
     *
     * @return a store-generated identifier (may be {@code null} or empty if not applicable)
     */
    String store(String queue, String rawPayload, long availableAtEpochSeconds);

    /**
     * Atomically claims and removes up to {@code limit} due jobs
     * ({@code availableAtEpochSeconds <= nowEpochSeconds}) for the given queue.
     * Implementations used in multi-instance deployments must make this atomic
     * so the same payload is not forwarded more than once.
     */
    List<String> claimDue(String queue, long nowEpochSeconds, int limit);

    /**
     * Optional count of pending delayed jobs for the given queue (used by monitoring/size checks).
     */
    default long count(String queue) {
        return 0L;
    }

    @Override
    default void close() {
        // Default no-op
    }
}
