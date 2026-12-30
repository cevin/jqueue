package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;

/**
 * Database-backed job record mirroring Laravel's DatabaseJob.
 */
public class DatabaseJob extends AbstractJob {

    private final DatabaseQueue databaseQueue;
    private final DatabaseJobStore.StoredJob reservation;

    public DatabaseJob(DatabaseQueue databaseQueue, DatabaseJobStore.StoredJob reservation,
                       String queue, String connectionName, JobPayload payload) {

        super(reservation.id(), queue, connectionName, reservation.payload(), payload);
        this.databaseQueue = databaseQueue;
        this.reservation = reservation;

    }

    public String getRecordId() {
        return reservation.id();
    }

    @Override
    public int attempts() {
        return reservation.attempts();
    }

    @Override
    protected void doDelete() {
        databaseQueue.deleteRecord(reservation);
    }

    @Override
    protected void doRelease(Duration delay) {
        databaseQueue.releaseRecord(reservation, delay);
    }
}
