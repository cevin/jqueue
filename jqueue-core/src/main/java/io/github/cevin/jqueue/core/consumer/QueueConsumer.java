package io.github.cevin.jqueue.core.consumer;

import io.github.cevin.jqueue.core.failed.FailedJobProvider;
import io.github.cevin.jqueue.core.lock.LockOptions;
import io.github.cevin.jqueue.core.failed.JobFailure;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.worker.WorkerThreadType;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Consumer contract mirroring Laravel's Queue Job handler with autonomous lifecycle hooks,
 * retry policy control, dynamic backoff schedule, retry deadline, and middleware pipeline.
 *
 * @param <T> deserialized payload data type
 */
@FunctionalInterface
public interface QueueConsumer<T> {

    void handle(T payload, JobContext context) throws Exception;

    /**
     * Logical handler name used for routing jobs. Defaults to the class name.
     */
    default String handlerName() {
        return getClass().getName();
    }

    /**
     * Default queue name associated with this consumer.
     */
    default String queue() {
        return "default";
    }

    /**
     * Default connection name associated with this consumer. Null means use manager default.
     */
    default String connection() {
        return null;
    }

    /**
     * Payload data class for automatic deserialization.
     */
    @SuppressWarnings("unchecked")
    default Class<T> payloadType() {

        return (Class<T>) String.class;
    }

    /**
     * Number of worker threads for this consumer. {@code 0} inherits the queue/connection/global default.
     */
    default int concurrency() {
        return 0;
    }

    /**
     * Sleep interval in milliseconds when the queue is empty.
     * A negative value inherits the queue/connection/global default; {@code 0} disables sleeping between polls.
     */
    default long sleepMillis() {
        return -1L;
    }

    /**
     * Thread model for this consumer. {@link WorkerThreadType#DEFAULT} inherits the queue/connection/global default.
     */
    default WorkerThreadType threadType() {
        return WorkerThreadType.DEFAULT;
    }

    /**
     * Max delivery attempts before moving to the failed job provider.
     */
    default Integer maxTries() {
        return null;
    }

    /** Business key for unique dispatch when the producer supplies this instance. */
    default String uniqueKey(T payload) {
        return null;
    }

    default LockOptions lockOptions() {
        return null;
    }

    /** Return null to inherit the configured failure store. */
    default FailedJobProvider failedJobProvider() {
        return null;
    }

    /** Called once the retry decision is known, including terminal failures. */
    default void onFail(JobFailure failure) {
    }

    /**
     * Base backoff delay between retries.
     */
    default Duration backoff() {
        return Duration.ZERO;
    }

    /**
     * Laravel-style per-attempt backoff schedule (e.g. {@code List.of(1s, 5s, 10s)}).
     * If empty, falls back to {@link #backoff()}.
     */
    default List<Duration> backoffSchedule() {
        return List.of();
    }

    /**
     * Computes dynamic retry delay for the given attempt (1-based) and exception.
     * Override to implement custom jitter or error-specific delays.
     */
    default Duration retryBackoff(int attempt, Throwable exception) {

        List<Duration> schedule = backoffSchedule();

        if (schedule != null && !schedule.isEmpty()) {
            int index = Math.min(schedule.size() - 1, Math.max(0, attempt - 1));
            return schedule.get(index);
        }

        return backoff();

    }

    /**
     * Optional deadline after which the job should no longer be retried (mirrors Laravel {@code retryUntil()}).
     */
    default Instant retryUntil(JobContext context) {
        return null;
    }

    /**
     * Determines whether the given exception is retryable.
     * Return {@code false} to fail fast immediately without consuming remaining retries.
     */
    default boolean shouldRetry(Throwable exception, int attempt) {
        return true;
    }

    /**
     * Execution timeout hint in seconds.
     */
    default long timeoutSeconds() {
        return 60L;
    }

    /**
     * Per-consumer middleware pipeline (runs after global registry middleware).
     */
    default List<JobMiddleware> middleware() {
        return List.of();
    }

    /**
     * Called right before {@link #handle(Object, JobContext)}.
     * Calling {@code context.delete()} or {@code context.release()} skips {@link #handle}.
     */
    default void onBefore(T payload, JobContext context) throws Exception {
        // Extension point
    }

    /**
     * Called after {@link #handle(Object, JobContext)} completes normally (and wasn't deleted/released as failed).
     */
    default void onSuccess(T payload, JobContext context) {
        // Extension point
    }

    /**
     * Called on every exception thrown by {@link #handle(Object, JobContext)} (or {@link #onBefore}).
     * Consumers can autonomously call {@code context.delete()} (ignore), {@code context.fail(ex)} (fail fast),
     * or {@code context.release(delay)} (custom retry delay) to override default worker retry behavior.
     */
    default void onException(T payload, JobContext context, Throwable exception) {
        // Extension point
    }

    /**
     * Called when all retry attempts are exhausted (or fast-failed) and the job permanently fails.
     */
    default void onFailed(T payload, JobContext context, Throwable exception) {
        // Extension point
    }
}
