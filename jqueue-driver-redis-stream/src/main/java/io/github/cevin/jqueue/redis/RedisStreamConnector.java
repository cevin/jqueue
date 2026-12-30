package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import redis.clients.jedis.JedisPool;

/**
 * Dedicated connector for the {@code redis-stream} driver (Redis Streams + delayed ZSet).
 */
public class RedisStreamConnector extends AbstractRedisConnector {

    public RedisStreamConnector(QueueManager queueManager) {
        this(queueManager, (RedisClientAdapter) null);
    }

    public RedisStreamConnector(QueueManager queueManager, JedisPool defaultPool) {
        this(queueManager, defaultPool == null ? null : new JedisClientAdapter(defaultPool, false));
    }

    public RedisStreamConnector(QueueManager queueManager, RedisClientAdapter defaultAdapter) {
        super(queueManager, defaultAdapter);
    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        RedisClientAdapter adapter = resolveAdapter(config);
        String keyPrefix = config.getString("prefix", "jqueue:");
        String consumerGroup = config.getString("consumerGroup", "jqueue-group");
        String consumerName = config.getString("consumerName", null);
        long blockMillis = config.getLong("blockMillis", 100L);
        boolean deleteOnAck = config.getBoolean("deleteOnAck", true);
        long migrateIntervalMillis = config.getLong("migrateIntervalMillis", 0L);

        RedisStreamQueue queue = new RedisStreamQueue(
                config.getName(),
                config.getDefaultQueue(),
                config.getRetryAfter(),
                queueManager.getSerializer(),
                adapter,
                keyPrefix,
                consumerGroup,
                consumerName,
                blockMillis,
                deleteOnAck,
                migrateIntervalMillis
        );
        queue.setOwnsClient(adapter != defaultAdapter && !config.hasOption("redisAdapter", "jedis", "jedisPool"));
        return queue;

    }
}
