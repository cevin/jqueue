package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import redis.clients.jedis.JedisPool;

/**
 * Dedicated connector for the {@code redis-lua} driver (List + ZSet + Lua scripts).
 */
public class RedisLuaConnector extends AbstractRedisConnector {

    public RedisLuaConnector(QueueManager queueManager) {
        this(queueManager, (RedisClientAdapter) null);
    }

    public RedisLuaConnector(QueueManager queueManager, JedisPool defaultPool) {
        this(queueManager, defaultPool == null ? null : new JedisClientAdapter(defaultPool, false));
    }

    public RedisLuaConnector(QueueManager queueManager, RedisClientAdapter defaultAdapter) {
        super(queueManager, defaultAdapter);
    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        RedisClientAdapter adapter = resolveAdapter(config);
        String keyPrefix = config.getString("prefix", "jqueue:");
        long migrateIntervalMillis = config.getLong("migrateIntervalMillis", 0L);

        RedisLuaQueue queue = new RedisLuaQueue(
                config.getName(),
                config.getDefaultQueue(),
                config.getRetryAfter(),
                queueManager.getSerializer(),
                adapter,
                keyPrefix,
                migrateIntervalMillis
        );
        queue.setOwnsClient(adapter != defaultAdapter && !config.hasOption("redisAdapter", "jedis", "jedisPool"));
        return queue;

    }
}
