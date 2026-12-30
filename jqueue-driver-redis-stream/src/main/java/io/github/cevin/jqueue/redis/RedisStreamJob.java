package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;

/**
 * Job instance for {@link RedisStreamQueue}.
 */
public class RedisStreamJob extends AbstractJob {

    private final RedisStreamQueue streamQueue;
    private final String entryId;
    private final int attempts;
    private final long deliveries;

    public RedisStreamJob(RedisStreamQueue streamQueue,
                          String queue,
                          String connectionName,
                          String entryId,
                          String rawBody,
                          JobPayload payload,
                          int attempts) {
        this(streamQueue, queue, connectionName, entryId, rawBody, payload, attempts, attempts);
    }

    RedisStreamJob(RedisStreamQueue streamQueue, String queue, String connectionName, String entryId,
                   String rawBody, JobPayload payload, int attempts, long deliveries) {

        super(entryId, queue, connectionName, rawBody, payload);
        this.streamQueue = streamQueue;
        this.entryId = entryId;
        this.attempts = attempts;
        this.deliveries = deliveries;

    }

    public String getEntryId() {
        return entryId;
    }

    @Override
    public int attempts() {
        return attempts;
    }

    @Override
    protected void doDelete() {
        streamQueue.ackAndDelete(getQueue(), entryId, deliveries);
    }

    @Override
    protected void doRelease(Duration delay) {
        streamQueue.releaseEntry(getQueue(), entryId, getRawBody(), delay, attempts, deliveries);
    }
}
