package io.github.cevin.jqueue.sync;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;

/**
 * Job representation for synchronous in-thread execution.
 */
public class SyncJob extends AbstractJob {

    private int attempts;
    private Throwable failure;

    public SyncJob(String jobId,
                   String queue,
                   String connectionName,
                   String rawBody,
                   JobPayload payload,
                   int attempts) {

        super(jobId, queue, connectionName, rawBody, payload);
        this.attempts = attempts;

    }

    @Override
    public int attempts() {
        return attempts;
    }

    public void incrementAttempts() {
        this.attempts++;
    }

    @Override
    protected void doDelete() {
        // Nothing persisted for sync jobs
    }

    @Override
    protected void doRelease(Duration delay) {
        // Synchronous jobs have no broker reservation.
    }

    @Override
    protected void doFail(Throwable exception) {
        failure = exception;
    }

    void throwIfFailed() {

        if (!hasFailed()) {
            return;
        }

        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }

        throw new QueueException("Sync job execution failed: " + getJobId(), failure);

    }
}
