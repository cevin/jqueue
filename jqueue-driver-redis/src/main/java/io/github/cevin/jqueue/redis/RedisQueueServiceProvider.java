package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;
import redis.clients.jedis.JedisPool;

/**
 * Laravel-style service provider for registering the {@code redis} driver
 * (supporting both {@code lua} and {@code stream} modes) using any {@link RedisClientAdapter}
 * or {@link JedisPool}.
 */
public class RedisQueueServiceProvider implements QueueServiceProvider {

    private final RedisClientAdapter defaultAdapter;

    public RedisQueueServiceProvider() {

        this((RedisClientAdapter) null);
    }

    public RedisQueueServiceProvider(JedisPool defaultPool) {

        this(defaultPool == null ? null : new JedisClientAdapter(defaultPool, false));
    }

    public RedisQueueServiceProvider(RedisClientAdapter defaultAdapter) {

        this.defaultAdapter = defaultAdapter;
    }

    @Override
    public void register(QueueManager manager) {

        manager.addConnector("redis", createConnector(manager));
    }

    protected RedisConnector createConnector(QueueManager manager) {

        return new RedisConnector(manager, defaultAdapter);
    }
}
