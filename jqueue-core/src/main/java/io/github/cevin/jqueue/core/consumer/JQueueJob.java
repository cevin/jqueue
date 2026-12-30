package io.github.cevin.jqueue.core.consumer;

import io.github.cevin.jqueue.core.failed.FailedJobProvider;
import io.github.cevin.jqueue.core.lock.LockOptions;
import io.github.cevin.jqueue.core.failed.JobFailure;
import io.github.cevin.jqueue.core.job.JobContext;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Self-contained, Laravel-style dispatchable job (mirrors {@code ShouldQueue} + {@code handle()}).
 * Users can dispatch instances directly without manually registering a {@link QueueConsumer}:
 * <pre>{@code
 * public record SendEmailJob(String to, String subject) implements JQueueJob {
 *     @Override
 *     public void handle(JobContext context) {
 *         MailService mail = context.getBean(MailService.class);
 *         mail.send(to, subject);
 *     }
 * }
 *
 * dispatcher.dispatch(new SendEmailJob("a@b.com", "Hello"));
 * }</pre>
 */
@FunctionalInterface
public interface JQueueJob {

    String HANDLER_PREFIX = "jqueue.job:";

    void handle(JobContext context) throws Exception;

    default String queue() {
        return "default";
    }

    default String connection() {
        return null;
    }

    default Duration delay() {
        return Duration.ZERO;
    }

    default Integer maxTries() {
        return null;
    }

    /** Business key for unique dispatch when the producer supplies this instance. */
    default String uniqueKey() {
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

    default Duration backoff() {
        return Duration.ZERO;
    }

    default List<Duration> backoffSchedule() {
        return List.of();
    }

    default Instant retryUntil(JobContext context) {
        return null;
    }

    default boolean shouldRetry(Throwable exception, int attempt) {
        return true;
    }

    default long timeoutSeconds() {
        return 60L;
    }

    default List<JobMiddleware> middleware() {
        return List.of();
    }

    default void onBefore(JobContext context) throws Exception {
    }

    default void onSuccess(JobContext context) {
    }

    default void onException(JobContext context, Throwable exception) {
    }

    default void onFailed(JobContext context, Throwable exception) {
    }
}
