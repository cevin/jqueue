package io.github.cevin.jqueue.core.event;

import io.github.cevin.jqueue.core.failed.JobFailure;

/**
 * Programmatic lifecycle interceptor/callback covering every stage of dispatch,
 * consumption, retry, failure, and graceful worker shutdown.
 * All methods are {@code default} so users only override the stages they care about.
 */
public interface QueueInterceptor {

    default void onFail(JobFailure failure) {
    }

    /**
     * Called right before a job is pushed into the queue.
     * Return {@code false} to cancel/suppress dispatching this job.
     */
    default boolean onDispatching(QueueEvent event) {
        return true;
    }

    /**
     * Called after a job has been pushed into the queue (includes assigned {@code jobId}).
     */
    default void onDispatched(QueueEvent event) {
    }

    /**
     * Called when a job is popped/received from the queue by a worker.
     */
    default void onJobReceived(QueueEvent event) {
    }

    /**
     * Called right before the consumer starts executing the job.
     */
    default void onJobStarting(QueueEvent event) {
    }

    /**
     * Called after the consumer finishes executing the job successfully (includes {@code elapsed}).
     */
    default void onJobSucceeded(QueueEvent event) {
    }

    /**
     * Called whenever the consumer throws an exception.
     */
    default void onJobException(QueueEvent event) {
    }

    /**
     * Called right before a failed attempt is released back for retry (includes retry {@code delay}).
     */
    default void onJobRetrying(QueueEvent event) {
    }

    /**
     * Called when a job permanently fails (retries exhausted or fast-failed).
     */
    default void onJobFailed(QueueEvent event) {
    }

    /**
     * Called when a worker starts polling.
     */
    default void onWorkerStarting(String connectionName, String queueName) {
    }

    /**
     * Called when a worker begins graceful shutdown.
     */
    default void onWorkerStopping(String connectionName, String queueName) {
    }

    /**
     * Called after a worker has finished draining in-flight jobs and stopped.
     */
    default void onWorkerStopped(String connectionName, String queueName) {
    }

    /**
     * Called when an unexpected error escapes the worker loop (worker remains alive).
     */
    default void onWorkerError(String connectionName, String queueName, Throwable error) {
    }

    /**
     * Called right before JQueue writes an internal SLF4J log entry.
     * Return {@code false} to suppress writing this log entry (e.g. for rate-limiting,
     * sampling, deduplication, or routing to an external alerting system).
     */
    default boolean onLog(QueueLogEvent event) {
        return true;
    }
}
