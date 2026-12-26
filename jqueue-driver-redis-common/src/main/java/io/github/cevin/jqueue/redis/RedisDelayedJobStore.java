package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.delay.DelayedJobStore;
import redis.clients.jedis.JedisPool;

import java.util.List;
import java.util.Objects;

/**
 * Redis ZSet-backed {@link DelayedJobStore} using atomic Lua claiming ({@link RedisLuaScripts#CLAIM_DUE_DELAYED})
 * via {@link RedisClientAdapter} (compatible with both Jedis and Spring Lettuce).
 * All timestamps use Unix epoch <strong>seconds</strong>.
 */
public class RedisDelayedJobStore implements DelayedJobStore {

    private final RedisClientAdapter client;
    private final String keyPrefix;

    public RedisDelayedJobStore(JedisPool pool) {
        this(new JedisClientAdapter(pool, false), "jqueue:delayed:");
    }

    public RedisDelayedJobStore(RedisClientAdapter client) {
        this(client, "jqueue:delayed:");
    }

    public RedisDelayedJobStore(RedisClientAdapter client, String keyPrefix) {

        this.client = Objects.requireNonNull(client, "client must not be null");
        this.keyPrefix = (keyPrefix == null || keyPrefix.isBlank()) ? "jqueue:delayed:" : keyPrefix;

    }

    protected String zsetKey(String queue) {
        return keyPrefix + ((queue == null || queue.isBlank()) ? "default" : queue);
    }

    @Override
    public String store(String queue, String rawPayload, long availableAtEpochSeconds) {

        client.zadd(zsetKey(queue), availableAtEpochSeconds, rawPayload);
        return "";

    }

    @Override
    public List<String> claimDue(String queue, long nowEpochSeconds, int limit) {

        if (limit <= 0) {
            return List.of();
        }

        List<String> claimed = client.evalList(
                RedisLuaScripts.CLAIM_DUE_DELAYED,
                List.of(zsetKey(queue)),
                List.of(String.valueOf(nowEpochSeconds), String.valueOf(limit))
        );

        return claimed == null ? List.of() : claimed;

    }

    @Override
    public long count(String queue) {
        return client.zcard(zsetKey(queue));
    }

    @Override
    public void close() {
        client.close();
    }
}
