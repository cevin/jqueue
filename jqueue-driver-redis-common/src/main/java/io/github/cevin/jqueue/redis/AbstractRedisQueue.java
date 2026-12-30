package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.lock.JobLockProvider;
import io.github.cevin.jqueue.core.lock.LockProviderFactory;
import io.github.cevin.jqueue.core.lock.LockStore;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import redis.clients.jedis.JedisPool;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Shared base class for both {@link RedisLuaQueue} and {@link RedisStreamQueue}.
 * Works against the unified {@link RedisClientAdapter} so either Jedis, Spring Data Redis
 * (Lettuce/Jedis), or a custom Redis client can be plugged in seamlessly.
 */
public abstract class AbstractRedisQueue extends AbstractQueue implements LockProviderFactory {

    private final RedisClientAdapter client;
    private boolean ownsClient;
    private final String keyPrefix;
    private final Duration retryAfter;
    private final long migrateIntervalMillis;
    private final Map<String, AtomicLong> lastMigrationByQueue = new ConcurrentHashMap<>();

    protected AbstractRedisQueue(String connectionName,
                                 String defaultQueue,
                                 Duration retryAfter,
                                 JobSerializer serializer,
                                 RedisClientAdapter client,
                                 String keyPrefix) {
        this(connectionName, defaultQueue, retryAfter, serializer, client, keyPrefix, 0L);
    }

    protected AbstractRedisQueue(String connectionName,
                                 String defaultQueue,
                                 Duration retryAfter,
                                 JobSerializer serializer,
                                 RedisClientAdapter client,
                                 String keyPrefix,
                                 long migrateIntervalMillis) {

        super(connectionName, defaultQueue, serializer);
        this.client = Objects.requireNonNull(client, "client must not be null");
        this.retryAfter = (retryAfter == null || retryAfter.isNegative()) ? Duration.ofSeconds(90) : retryAfter;
        this.keyPrefix = (keyPrefix == null || keyPrefix.isBlank()) ? "jqueue:" : keyPrefix;
        this.migrateIntervalMillis = Math.max(0L, migrateIntervalMillis);

    }

    protected AbstractRedisQueue(String connectionName,
                                 String defaultQueue,
                                 Duration retryAfter,
                                 JobSerializer serializer,
                                 JedisPool jedisPool,
                                 boolean ownsPool,
                                 String keyPrefix) {

        this(connectionName, defaultQueue, retryAfter, serializer,
                new JedisClientAdapter(jedisPool, ownsPool), keyPrefix);
        this.ownsClient = ownsPool;

    }

    void setOwnsClient(boolean ownsClient) {
        this.ownsClient = ownsClient;
    }

    @Override
    public JobLockProvider createLockProvider(LockStore store) {

        if (!"redis".equals(store.driver())) {
            throw new QueueException("Expected a redis lock store");
        }

        return new RedisJobLockProvider(client, store.prefix());

    }

    public RedisClientAdapter getClient() {
        return client;
    }

    public String getKeyPrefix() {
        return keyPrefix;
    }

    public Duration getRetryAfter() {
        return retryAfter;
    }

    public long getMigrateIntervalMillis() {
        return migrateIntervalMillis;
    }

    /**
     * Checks whether the configured {@code migrateIntervalMillis} has elapsed so expired
     * delayed/reserved migrations run at a controlled cadence instead of every pop.
     */
    protected boolean shouldMigrateNow(long nowMillis) {
        return shouldMigrateNow(getDefaultQueue(), nowMillis);
    }

    protected boolean shouldMigrateNow(String queue, long nowMillis) {

        if (migrateIntervalMillis <= 0L) {
            return true;
        }

        AtomicLong lastMigrateMillis = lastMigrationByQueue.computeIfAbsent(resolveQueue(queue), k -> new AtomicLong());
        long prev = lastMigrateMillis.get();

        if (nowMillis - prev < migrateIntervalMillis) {
            return false;
        }

        return lastMigrateMillis.compareAndSet(prev, nowMillis);

    }

    protected String queueKey(String queue) {
        return keyPrefix + resolveQueue(queue);
    }

    protected String delayedKey(String queue) {
        return queueKey(queue) + ":delayed";
    }

    protected String reservedKey(String queue) {
        return queueKey(queue) + ":reserved";
    }

    protected String attemptsKey(String queue) {
        return queueKey(queue) + ":attempts";
    }

    public abstract RedisMode getMode();

    @Override
    public void close() {

        if (ownsClient) {
            client.close();
        }

    }
}
