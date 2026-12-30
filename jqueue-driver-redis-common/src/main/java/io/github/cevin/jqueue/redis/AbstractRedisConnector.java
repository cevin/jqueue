package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.QueueConnector;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Shared Redis client resolution helper extended by {@link RedisLuaConnector}
 * and {@link RedisStreamConnector}.
 * <ol>
 *     <li>{@code redisAdapter} option ({@link RedisClientAdapter})</li>
 *     <li>{@code jedisPool} option ({@link JedisPool})</li>
 *     <li>{@code jedis} option (single {@link Jedis})</li>
 *     <li>default {@link RedisClientAdapter} when no host or port is configured</li>
 *     <li>fallback {@code host} / {@code port} creating an owned {@link JedisPool}</li>
 * </ol>
 */
public abstract class AbstractRedisConnector implements QueueConnector {

    protected final QueueManager queueManager;
    protected final RedisClientAdapter defaultAdapter;

    protected AbstractRedisConnector(QueueManager queueManager, RedisClientAdapter defaultAdapter) {

        this.queueManager = queueManager;
        this.defaultAdapter = defaultAdapter;

    }

    protected RedisClientAdapter resolveAdapter(QueueConnectionConfig config) {

        RedisClientAdapter optionAdapter = config.getOption("redisAdapter", RedisClientAdapter.class);

        if (optionAdapter != null) {
            return optionAdapter;
        }

        JedisPool optionPool = config.getOption("jedisPool", JedisPool.class);

        if (optionPool != null) {
            return new JedisClientAdapter(optionPool, false);
        }

        Jedis optionJedis = config.getOption("jedis", Jedis.class);

        if (optionJedis != null) {
            return new JedisClientAdapter(optionJedis);
        }

        if (defaultAdapter != null && !config.hasOption("host", "port")) {
            return defaultAdapter;
        }

        return new JedisClientAdapter(buildPool(config), true);

    }

    protected JedisPool buildPool(QueueConnectionConfig config) {

        String host = config.getString("host", "localhost");
        int port = config.getInt("port", 6379);
        int timeoutMillis = config.getInt("timeoutMillis", 2000);
        String password = config.getString("password", null);
        int database = config.getInt("database", 0);
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(config.getInt("maxTotal", 16));
        return new JedisPool(poolConfig, host, port, timeoutMillis, password, database);

    }
}
