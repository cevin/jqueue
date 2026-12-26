package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;

/**
 * Job instance for {@link RedisLuaQueue}.
 */
public class RedisLuaJob extends AbstractJob {

    private final RedisLuaQueue redisQueue;
    private final String reservedRaw;
    private final int attempts;

    public RedisLuaJob(RedisLuaQueue redisQueue,
                       String queue,
                       String connectionName,
                       String reservedRaw,
                       JobPayload payload,
                       int attempts) {

        super(payload.getId(), queue, connectionName, reservedRaw, payload);
        this.redisQueue = redisQueue;
        this.reservedRaw = reservedRaw;
        this.attempts = attempts;

    }

    @Override
    public int attempts() {
        return attempts;
    }

    @Override
    protected void doDelete() {
        redisQueue.deleteReserved(getQueue(), reservedRaw);
    }

    @Override
    protected void doRelease(Duration delay) {
        redisQueue.releaseReserved(getQueue(), reservedRaw, delay);
    }
}
