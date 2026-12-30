package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import redis.clients.jedis.JedisPool;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Redis Streams queue driver using XADD / XGROUP / XREADGROUP / XACK / expired-message claim,
 * operating via {@link RedisClientAdapter}.
 * Supports delayed jobs seamlessly via a companion ZSet migrated atomically by Lua.
 */
public class RedisStreamQueue extends AbstractRedisQueue {

    public static final String PAYLOAD_FIELD = "payload";

    private final String consumerGroup;
    private final String consumerName;
    private final long blockMillis;
    private final boolean deleteOnAck;
    private final Set<String> initializedGroups = ConcurrentHashMap.newKeySet();

    public RedisStreamQueue(String connectionName,
                            String defaultQueue,
                            Duration retryAfter,
                            JobSerializer serializer,
                            RedisClientAdapter client,
                            String keyPrefix,
                            String consumerGroup,
                            String consumerName,
                            long blockMillis,
                            boolean deleteOnAck) {
        this(connectionName, defaultQueue, retryAfter, serializer, client, keyPrefix,
                consumerGroup, consumerName, blockMillis, deleteOnAck, 0L);
    }

    public RedisStreamQueue(String connectionName,
                            String defaultQueue,
                            Duration retryAfter,
                            JobSerializer serializer,
                            RedisClientAdapter client,
                            String keyPrefix,
                            String consumerGroup,
                            String consumerName,
                            long blockMillis,
                            boolean deleteOnAck,
                            long migrateIntervalMillis) {

        super(connectionName, defaultQueue, retryAfter, serializer, client, keyPrefix, migrateIntervalMillis);
        this.consumerGroup = (consumerGroup == null || consumerGroup.isBlank()) ? "jqueue-group" : consumerGroup;
        this.consumerName = (consumerName == null || consumerName.isBlank())
                ? "worker-" + UUID.randomUUID().toString().substring(0, 8) : consumerName;
        this.blockMillis = Math.max(0L, blockMillis);
        this.deleteOnAck = deleteOnAck;

    }

    public RedisStreamQueue(String connectionName,
                            String defaultQueue,
                            Duration retryAfter,
                            JobSerializer serializer,
                            JedisPool jedisPool,
                            boolean ownsPool,
                            String keyPrefix,
                            String consumerGroup,
                            String consumerName,
                            long blockMillis,
                            boolean deleteOnAck) {

        this(connectionName, defaultQueue, retryAfter, serializer,
                new JedisClientAdapter(jedisPool, ownsPool), keyPrefix,
                consumerGroup, consumerName, blockMillis, deleteOnAck);

    }

    @Override
    public RedisMode getMode() {
        return RedisMode.STREAM;
    }

    public String getConsumerGroup() {
        return consumerGroup;
    }

    public String getConsumerName() {
        return consumerName;
    }

    protected String streamKey(String queue) {
        return queueKey(queue) + ":stream";
    }

    @Override
    protected String doPush(String queue, JobPayload payload) {
        return pushRaw(queue, serializePayload(payload));
    }

    @Override
    public String pushRaw(String queue, String rawPayload) {

        String key = streamKey(queue);
        ensureConsumerGroup(key);
        return getClient().xadd(key, PAYLOAD_FIELD, rawPayload);

    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {

        String raw = serializePayload(payload);
        long availableAt = Instant.now().plus(delay).toEpochMilli();
        ensureConsumerGroup(streamKey(queue));
        getClient().zadd(delayedKey(queue), availableAt, raw);
        return payload.getId();

    }

    @Override
    protected Job doPop(String queue) {

        String key = streamKey(queue);
        long nowMillis = Instant.now().toEpochMilli();
        ensureConsumerGroup(key);

        if (shouldMigrateNow(queue, nowMillis)) {
            migrateDelayedToStream(delayedKey(queue), key, nowMillis);
        }

        RedisClientAdapter.StreamMessage reclaimed = getClient().claimExpired(
                key, consumerGroup, consumerName, getRetryAfter().toMillis()
        );

        if (reclaimed != null) {
            return toStreamJob(queue, key, reclaimed);
        }

        List<RedisClientAdapter.StreamMessage> entries = getClient().xreadGroup(
                consumerGroup, consumerName, key, 1, blockMillis
        );

        if (entries == null || entries.isEmpty()) {
            return null;
        }

        return toStreamJob(queue, key, entries.get(0));

    }

    protected void ensureConsumerGroup(String streamKey) {

        if (initializedGroups.contains(streamKey)) {
            return;
        }

        getClient().xgroupCreate(streamKey, consumerGroup, "0-0", true);
        initializedGroups.add(streamKey);

    }

    protected void migrateDelayedToStream(String delayedZSet, String streamKey, long nowMillis) {

        getClient().evalLong(
                RedisLuaScripts.MIGRATE_EXPIRED_TO_STREAM,
                List.of(delayedZSet, streamKey),
                List.of(String.valueOf(nowMillis), PAYLOAD_FIELD)
        );

    }

    private Job toStreamJob(String queue, String streamKey, RedisClientAdapter.StreamMessage entry) {

        String raw = entry.fields().get(PAYLOAD_FIELD);
        JobPayload payload = deserializePayload(raw);
        Long pendingCount = getClient().xpendingDeliveryCount(streamKey, consumerGroup, entry.id(), consumerName);
        int attempts = pendingCount != null
                ? (int) Math.max(1L, pendingCount)
                : (int) Math.max(1L, getClient().hincrBy(attemptsKey(queue), payload.getId(), 1));
        return new RedisStreamJob(this, queue, getConnectionName(), entry.id(), raw, payload, attempts);

    }

    protected void ackAndDelete(String queue, String entryId) {

        String key = streamKey(queue);
        getClient().xack(key, consumerGroup, entryId);

        if (deleteOnAck) {
            getClient().xdel(key, entryId);
        }

    }

    protected void releaseEntry(String queue, String entryId, String rawBody, Duration delay) {

        String key = streamKey(queue);
        getClient().xack(key, consumerGroup, entryId);

        if (deleteOnAck) {
            getClient().xdel(key, entryId);
        }

        if (delay == null || delay.isZero() || delay.isNegative()) {
            getClient().xadd(key, PAYLOAD_FIELD, rawBody);
        } else {
            long availableAt = Instant.now().plus(delay).toEpochMilli();
            getClient().zadd(delayedKey(queue), availableAt, rawBody);
        }

    }

    @Override
    public long size(String queue) {

        long streamLen = getClient().xlen(streamKey(queue));
        long delayedLen = getClient().zcard(delayedKey(queue));
        return streamLen + delayedLen;

    }
}
