package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;

/**
 * Database-backed job record mirroring Laravel's DatabaseJob.
 */
public class DatabaseJob extends AbstractJob {

    private final DatabaseQueue databaseQueue;
    private final String recordId;
    private final int attempts;

    public DatabaseJob(DatabaseQueue databaseQueue,
                       String recordId,
                       String queue,
                       String connectionName,
                       String rawBody,
                       JobPayload payload,
                       int attempts) {

        super(recordId, queue, connectionName, rawBody, payload);
        this.databaseQueue = databaseQueue;
        this.recordId = recordId;
        this.attempts = attempts;

    }

    public String getRecordId() {
        return recordId;
    }

    @Override
    public int attempts() {
        return attempts;
    }

    @Override
    protected void doDelete() {
        databaseQueue.deleteRecord(recordId);
    }

    @Override
    protected void doRelease(Duration delay) {
        databaseQueue.releaseRecord(recordId, delay);
    }
}
