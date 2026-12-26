package io.github.cevin.jqueue.core.admin;

/**
 * Lifecycle state of a {@link io.github.cevin.jqueue.core.worker.QueueWorker}.
 */
public enum WorkerState {
    RUNNING,
    PAUSED,
    STOPPED
}
