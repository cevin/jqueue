package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import redis.clients.jedis.JedisPool;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Laravel-style Redis queue driver backed by List + ZSet(delayed) + ZSet(reserved)
 * and atomic Lua scripts, operating via {@link RedisClientAdapter}.
 */
public class RedisLuaQueue extends AbstractRedisQueue {

    public RedisLuaQueue(String connectionName,
                         String defaultQueue,
                         Duration retryAfter,
                         JobSerializer serializer,
                         RedisClientAdapter client,
                         String keyPrefix) {
        this(connectionName, defaultQueue, retryAfter, serializer, client, keyPrefix, 0L);
    }

    public RedisLuaQueue(String connectionName,
                         String defaultQueue,
                         Duration retryAfter,
                         JobSerializer serializer,
                         RedisClientAdapter client,
                         String keyPrefix,
                         long migrateIntervalMillis) {
        super(connectionName, defaultQueue, retryAfter, serializer, client, keyPrefix, migrateIntervalMillis);
    }

    public RedisLuaQueue(String connectionName,
                         String defaultQueue,
                         Duration retryAfter,
                         JobSerializer serializer,
                         JedisPool jedisPool,
                         boolean ownsPool,
                         String keyPrefix) {
        super(connectionName, defaultQueue, retryAfter, serializer, jedisPool, ownsPool, keyPrefix);
    }

    @Override
    public RedisMode getMode() {
        return RedisMode.LUA;
    }

    @Override
    protected String doPush(String queue, JobPayload payload) {

        pushRaw(queue, serializePayload(payload));
        return payload.getId();

    }

    @Override
    public String pushRaw(String queue, String rawPayload) {

        getClient().rpush(queueKey(queue), rawPayload);
        return deserializePayload(rawPayload).getId();

    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {

        String raw = serializePayload(payload);
        long availableAt = Instant.now().plus(delay).toEpochMilli();
        getClient().zadd(delayedKey(queue), availableAt, raw);
        return payload.getId();

    }

    @Override
    protected Job doPop(String queue) {

        String readyKey = queueKey(queue);
        String delayed = delayedKey(queue);
        String reserved = reservedKey(queue);
        String attempts = attemptsKey(queue);
        long nowMillis = Instant.now().toEpochMilli();
        long reservedUntil = nowMillis + getRetryAfter().toMillis();

        if (shouldMigrateNow(queue, nowMillis)) {
            migrateExpired(delayed, readyKey, nowMillis);
            migrateExpired(reserved, readyKey, nowMillis);
        }

        List<String> list = getClient().evalList(
                RedisLuaScripts.POP_AND_RESERVE,
                List.of(readyKey, reserved, attempts),
                List.of(String.valueOf(reservedUntil))
        );

        if (list == null || list.size() < 2) {
            return null;
        }

        String rawJob = list.get(0);
        int attemptCount = Integer.parseInt(list.get(1));
        JobPayload payload = deserializePayload(rawJob);
        return new RedisLuaJob(this, queue, getConnectionName(), rawJob, payload, attemptCount);

    }

    protected void migrateExpired(String fromZSet, String toList, long nowMillis) {

        getClient().evalLong(
                RedisLuaScripts.MIGRATE_EXPIRED_TO_LIST,
                List.of(fromZSet, toList),
                List.of(String.valueOf(nowMillis))
        );

    }

    protected void deleteReserved(String queue, String rawJob) {

        getClient().evalLong(
                RedisLuaScripts.DELETE_RESERVED,
                List.of(reservedKey(queue), attemptsKey(queue)),
                List.of(rawJob)
        );

    }

    protected void releaseReserved(String queue, String rawJob, Duration delay) {

        if (delay == null || delay.isZero() || delay.isNegative()) {
            getClient().evalLong(
                    RedisLuaScripts.RELEASE,
                    List.of(reservedKey(queue), queueKey(queue)),
                    List.of(rawJob, "0")
            );
        } else {
            long availableAt = Instant.now().plus(delay).toEpochMilli();
            getClient().evalLong(
                    RedisLuaScripts.RELEASE,
                    List.of(reservedKey(queue), delayedKey(queue)),
                    List.of(rawJob, String.valueOf(availableAt))
            );
        }

    }

    @Override
    public long size(String queue) {

        return getClient().evalLong(
                RedisLuaScripts.SIZE,
                List.of(queueKey(queue), delayedKey(queue), reservedKey(queue)),
                List.of()
        );

    }
}
