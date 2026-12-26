package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;
import redis.clients.jedis.JedisPool;

/**
 * Service provider registering the dedicated {@code redis-lua} driver.
 */
public class RedisLuaQueueServiceProvider implements QueueServiceProvider {

    private final RedisClientAdapter defaultAdapter;

    public RedisLuaQueueServiceProvider() {
        this((RedisClientAdapter) null);
    }

    public RedisLuaQueueServiceProvider(JedisPool defaultPool) {
        this(defaultPool == null ? null : new JedisClientAdapter(defaultPool, false));
    }

    public RedisLuaQueueServiceProvider(RedisClientAdapter defaultAdapter) {
        this.defaultAdapter = defaultAdapter;
    }

    @Override
    public void register(QueueManager manager) {
        manager.addConnector("redis-lua", createConnector(manager));
    }

    protected RedisLuaConnector createConnector(QueueManager manager) {
        return new RedisLuaConnector(manager, defaultAdapter);
    }
}
