package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.MalformedPayloadException;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import redis.clients.jedis.JedisPool;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
    public static final String ATTEMPTS_META = "_jqueue_redis_stream_attempts";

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
        setOwnsClient(ownsPool);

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
        JobPayload payload = decodeDelivery(raw);
        Long pendingCount = getClient().xpendingDeliveryCount(streamKey, consumerGroup, entry.id(), consumerName);

        // Use the same owner and delivery count for both attempt accounting and the final ACK.
        long deliveries = pendingCount != null ? pendingCount : getClient().evalLong(
                RedisLuaScripts.STREAM_DELIVERIES, List.of(streamKey), List.of(consumerGroup, entry.id(), consumerName));

        if (deliveries <= 0) {
            return null;
        }

        int previous;

        try {
            previous = previousAttempts(payload);
        } catch (MalformedPayloadException ex) {
            payload = JobPayload.malformed(ex);
            previous = 0;
        }

        int attempts = deliveries >= Integer.MAX_VALUE - previous ? Integer.MAX_VALUE : previous + (int) deliveries;
        return new RedisStreamJob(this, queue, getConnectionName(), entry.id(), raw, payload, attempts, deliveries);

    }

    private int previousAttempts(JobPayload payload) {

        String previous = payload.getMetadata().get(ATTEMPTS_META);

        if (previous == null) {
            return 0;
        }

        try {
            return Math.max(0, Integer.parseInt(previous));
        } catch (NumberFormatException ex) {
            throw new MalformedPayloadException("Invalid Stream attempt count for job " + payload.getId(), ex);
        }

    }

    protected void ackAndDelete(String queue, String entryId, long deliveries) {
        finishEntry(queue, entryId, deliveries, null, 0L);
    }

    protected void releaseEntry(String queue, String entryId, String rawBody, Duration delay,
                                int attempts, long deliveries) {

        // XADD creates a new entry whose delivery counter starts at one, including after delayed migration.
        JobPayload retry = deserializePayload(rawBody);
        Map<String, String> metadata = new LinkedHashMap<>(retry.getMetadata());
        metadata.put(ATTEMPTS_META, Integer.toString(attempts));
        retry.setMetadata(metadata);

        long due = delay == null || delay.isNegative() || delay.isZero() ? 0L : Instant.now().plus(delay).toEpochMilli();
        finishEntry(queue, entryId, deliveries, serializePayload(retry), due);

    }

    private void finishEntry(String queue, String entryId, long deliveries, String retry, long due) {

        String stream = streamKey(queue);
        List<String> keys = due > 0 ? List.of(stream, delayedKey(queue)) : List.of(stream);
        List<String> args = new ArrayList<>(List.of(consumerGroup, entryId, consumerName,
                Long.toString(deliveries), deleteOnAck ? "1" : "0"));

        if (retry != null) {
            args.add(retry);
            args.add(Long.toString(due));
            args.add(PAYLOAD_FIELD);
        }

        if (getClient().evalLong(RedisLuaScripts.FINISH_STREAM_ENTRY, keys, args) != 1L) {
            throw new QueueException("Stream entry " + stream + "/" + entryId + " is no longer owned by this delivery");
        }

    }

    @Override
    public long size(String queue) {

        long streamLen = getClient().xlen(streamKey(queue));
        long delayedLen = getClient().zcard(delayedKey(queue));
        return streamLen + delayedLen;

    }
}
