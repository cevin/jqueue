package io.github.cevin.jqueue.core.worker;

import io.github.cevin.jqueue.core.job.Job;

/**
 * Lifecycle listener mirroring Laravel's Queue::before / after / failing / exceptionOccurred hooks.
 */
public interface WorkerListener {

    default void beforeProcess(Job job) {
    }

    default void afterProcess(Job job) {
    }

    default void onException(Job job, Throwable exception) {
    }

    default void onFailed(Job job, Throwable exception) {
    }
}
