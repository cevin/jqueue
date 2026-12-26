package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;
import redis.clients.jedis.JedisPool;

/**
 * Service provider registering the dedicated {@code redis-stream} driver.
 */
public class RedisStreamQueueServiceProvider implements QueueServiceProvider {

    private final RedisClientAdapter defaultAdapter;

    public RedisStreamQueueServiceProvider() {
        this((RedisClientAdapter) null);
    }

    public RedisStreamQueueServiceProvider(JedisPool defaultPool) {
        this(defaultPool == null ? null : new JedisClientAdapter(defaultPool, false));
    }

    public RedisStreamQueueServiceProvider(RedisClientAdapter defaultAdapter) {
        this.defaultAdapter = defaultAdapter;
    }

    @Override
    public void register(QueueManager manager) {
        manager.addConnector("redis-stream", createConnector(manager));
    }

    protected RedisStreamConnector createConnector(QueueManager manager) {
        return new RedisStreamConnector(manager, defaultAdapter);
    }
}
