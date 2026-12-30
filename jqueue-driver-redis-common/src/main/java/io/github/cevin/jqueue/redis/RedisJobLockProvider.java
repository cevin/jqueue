package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.lock.JobLockProvider;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Distributed {@link JobLockProvider} backed by Redis {@code SET key value NX PX ttl}.
 * Works seamlessly with Jedis, Spring Data Redis (Lettuce/Jedis), or any custom {@link RedisClientAdapter}.
 */
public class RedisJobLockProvider implements JobLockProvider {

    private final RedisClientAdapter client;
    private final String keyPrefix;

    public RedisJobLockProvider(RedisClientAdapter client) {
        this(client, "jqueue:lock:");
    }

    public RedisJobLockProvider(RedisClientAdapter client, String keyPrefix) {

        this.client = Objects.requireNonNull(client, "client must not be null");
        this.keyPrefix = (keyPrefix == null || keyPrefix.isBlank()) ? "jqueue:lock:" : keyPrefix;

    }

    private String fullKey(String key) {
        return keyPrefix + key;
    }

    @Override
    public boolean isConflict(String key) {

        if (key == null || key.isBlank()) {
            return false;
        }

        return client.exists(fullKey(key));

    }

    @Override
    public boolean acquire(String key, String token, Duration ttl) {

        if (key == null || key.isBlank()) {
            return true;
        }

        long ttlMillis = (ttl == null || ttl.isNegative() || ttl.isZero())
                ? Duration.ofMinutes(5).toMillis() : ttl.toMillis();
        return client.setIfAbsent(fullKey(key), token, Math.max(1, ttlMillis));

    }

    @Override
    public void release(String key, String token) {

        if (key != null && !key.isBlank()) {
            client.evalLong(RedisLuaScripts.RELEASE_LOCK, List.of(fullKey(key)), List.of(token));
        }

    }
}
