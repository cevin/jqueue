package io.github.cevin.jqueue.redis;

import java.util.List;
import java.util.Map;

/**
 * Unified Redis command adapter decoupling {@link RedisLuaQueue} and {@link RedisStreamQueue}
 * from any specific Redis client library (Jedis, Spring Data Redis / Lettuce, custom client).
 */
public interface RedisClientAdapter extends AutoCloseable {

    record StreamMessage(String id, Map<String, String> fields) {
    }

    long rpush(String key, String value);

    long zadd(String key, double score, String member);

    long zcard(String key);

    /**
     * Evaluates a Lua script returning a list (e.g. {@link RedisLuaScripts#POP_AND_RESERVE}).
     * Returns {@code null} or empty list if the script returns false/nil.
     */
    List<String> evalList(String script, List<String> keys, List<String> args);

    /**
     * Evaluates a Lua script returning a long integer.
     */
    long evalLong(String script, List<String> keys, List<String> args);

    long hincrBy(String key, String field, long delta);

    String xadd(String key, String field, String value);

    void xgroupCreate(String key, String group, String startId, boolean mkStream);

    List<StreamMessage> xreadGroup(String group, String consumer, String key, int count, long blockMillis);

    long xack(String key, String group, String id);

    long xdel(String key, String id);

    long xlen(String key);

    /**
     * Atomically sets {@code key} to {@code value} with TTL in milliseconds if the key does not exist.
     */
    default boolean setIfAbsent(String key, String value, long ttlMillis) {

        throw new UnsupportedOperationException("setIfAbsent is not implemented by " + getClass().getName());
    }

    /**
     * Returns {@code true} if {@code key} currently exists.
     */
    default boolean exists(String key) {

        throw new UnsupportedOperationException("exists is not implemented by " + getClass().getName());
    }

    /**
     * Deletes {@code key}.
     */
    default long deleteKey(String key) {

        throw new UnsupportedOperationException("deleteKey is not implemented by " + getClass().getName());
    }

    /**
     * Attempts to reclaim a single expired pending message idle for at least {@code minIdleMillis}.
     * Returns {@code null} if none available.
     */
    StreamMessage claimExpired(String key, String group, String consumer, long minIdleMillis);

    /**
     * Returns delivery count for the given pending stream entry id, or {@code null} if unavailable.
     */
    Long xpendingDeliveryCount(String key, String group, String id, String consumer);

    @Override
    default void close() {

        // Default no-op for externally managed connections
    }
}
