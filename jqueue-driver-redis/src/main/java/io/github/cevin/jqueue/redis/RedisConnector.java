package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.QueueConnector;
import io.github.cevin.jqueue.core.QueueManager;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Connector for Redis queues supporting both {@link RedisMode#LUA} (default)
 * and {@link RedisMode#STREAM} via the {@code mode} connection option.
 * Unified resolution order:
 * <ol>
 *     <li>{@code redisAdapter} option ({@link RedisClientAdapter})</li>
 *     <li>{@code jedisPool} option ({@link JedisPool})</li>
 *     <li>{@code jedis} option (single {@link Jedis})</li>
 *     <li>default {@link RedisClientAdapter} injected by constructor / Spring starter</li>
 *     <li>fallback {@code host} / {@code port} creating an owned {@link JedisPool}</li>
 * </ol>
 */
public class RedisConnector implements QueueConnector {

    private final QueueManager queueManager;
    private final RedisClientAdapter defaultAdapter;

    public RedisConnector(QueueManager queueManager) {
        this(queueManager, (RedisClientAdapter) null);
    }

    public RedisConnector(QueueManager queueManager, JedisPool defaultPool) {
        this(queueManager, defaultPool == null ? null : new JedisClientAdapter(defaultPool, false));
    }

    public RedisConnector(QueueManager queueManager, RedisClientAdapter defaultAdapter) {

        this.queueManager = queueManager;
        this.defaultAdapter = defaultAdapter;

    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        RedisClientAdapter adapter = resolveAdapter(config);
        RedisMode mode = RedisMode.fromString(config.getString("mode", "lua"));
        String keyPrefix = config.getString("prefix", "jqueue:");

        return switch (mode) {
            case STREAM -> createStreamQueue(config, adapter, keyPrefix);
            case LUA -> createLuaQueue(config, adapter, keyPrefix);
        };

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

        if (defaultAdapter != null) {
            return defaultAdapter;
        }

        return new JedisClientAdapter(buildPool(config), true);

    }

    protected Queue createLuaQueue(QueueConnectionConfig config,
                                   RedisClientAdapter adapter,
                                   String keyPrefix) {

        return new RedisLuaQueue(
                config.getName(),
                config.getDefaultQueue(),
                config.getRetryAfter(),
                queueManager.getSerializer(),
                adapter,
                keyPrefix
        );

    }

    protected Queue createStreamQueue(QueueConnectionConfig config,
                                      RedisClientAdapter adapter,
                                      String keyPrefix) {

        String consumerGroup = config.getString("consumerGroup", "jqueue-group");
        String consumerName = config.getString("consumerName", null);
        long blockMillis = config.getLong("blockMillis", 100L);
        boolean deleteOnAck = config.getBoolean("deleteOnAck", true);
        return new RedisStreamQueue(
                config.getName(),
                config.getDefaultQueue(),
                config.getRetryAfter(),
                queueManager.getSerializer(),
                adapter,
                keyPrefix,
                consumerGroup,
                consumerName,
                blockMillis,
                deleteOnAck
        );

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
