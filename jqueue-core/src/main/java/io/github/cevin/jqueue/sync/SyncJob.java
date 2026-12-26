package io.github.cevin.jqueue.sync;

import io.github.cevin.jqueue.core.AbstractJob;
import io.github.cevin.jqueue.core.JobPayload;

import java.time.Duration;

/**
 * Job representation for synchronous in-thread execution.
 */
public class SyncJob extends AbstractJob {

    private int attempts;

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

        // Handled inline by SyncQueue retry loop
    }
}
