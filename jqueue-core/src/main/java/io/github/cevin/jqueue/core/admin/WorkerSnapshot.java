package io.github.cevin.jqueue.core.admin;

import java.time.Instant;

/**
 * Read-only runtime status snapshot of a single {@link QueueWorker},
 * exposed by {@link QueueAdmin} for custom monitoring endpoints or dashboards.
 */
public record WorkerSnapshot(
        String connectionName,
        String queueName,
        boolean running,
        boolean paused,
        int concurrency,
        int activeJobs,
        int processedJobs,
        int failedJobs,
        Instant startedAt,
        Instant lastProcessedAt,
        String lastError
) {

    public WorkerState state() {

        if (!running) {
            return WorkerState.STOPPED;
        }

        return paused ? WorkerState.PAUSED : WorkerState.RUNNING;

    }
}
