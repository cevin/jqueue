package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.lock.LockStore;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.worker.WorkerOptions;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class RedisStreamQueueIT {

    private final String prefix = "jqueue-it:" + UUID.randomUUID() + ":";
    private final String stream = prefix + "q:stream";
    private final String delayed = prefix + "q:delayed";

    @Test
    void releaseComparesTokenUsingExistingRedisClient() {

        try (Jedis redis = new Jedis("127.0.0.1", 6379); QueueManager manager = new QueueManager()) {

            manager.registerProvider(new RedisStreamQueueServiceProvider(new JedisClientAdapter(redis)));
            manager.boot().addConnectionConfig(QueueConnectionConfig.builder("test", "redis-stream").build());
            manager.locks().register("shared", new LockStore("redis", "test", prefix, null, null));
            var lock = manager.locks().provider("memory", "shared");

            try {

                assertTrue(lock.acquire("key", "new", Duration.ofSeconds(5)));
                lock.release("key", "stale");
                assertEquals("new", redis.get(prefix + "key"));
                lock.release("key", "new");
                assertFalse(redis.exists(prefix + "key"));

            } finally {
                redis.del(prefix + "key");
            }

        }

    }

    @Test
    void workerStopsAtMaxTriesAfterRequeue() {

        try (Jedis redis = new Jedis("127.0.0.1", 6379); QueueManager manager = new QueueManager()) {

            try {

                manager.registerProvider(new RedisStreamQueueServiceProvider(new JedisClientAdapter(redis)));
                manager.boot().addConnectionConfig(QueueConnectionConfig.builder("test", "redis-stream")
                        .option("prefix", prefix).option("blockMillis", 1).build());
                List<Integer> attempts = new ArrayList<>();
                manager.getConsumerRegistry().register("bad", (value, context) -> {
                    attempts.add(context.attempts());
                    throw new IllegalStateException("retry");
                });
                manager.dispatcher().dispatch("bad", "data").onConnection("test").onQueue("q").maxTries(2).sendOrException();

                var worker = manager.createWorker("test", "q", WorkerOptions.defaults());
                assertTrue(worker.runNextJob());
                assertTrue(worker.runNextJob());
                assertFalse(worker.runNextJob());
                assertEquals(List.of(1, 2), attempts);
                assertEquals(1, manager.getFailedJobProvider().all().size());
                assertEquals(0, redis.xlen(stream));

            } finally {
                redis.del(stream, delayed);
            }

        }

    }

    @Test
    void failedWriteKeepsPendingEntryAndReclaimInvalidatesOldDelivery() throws InterruptedException {

        try (Jedis redis = new Jedis("127.0.0.1", 6379); QueueManager manager = new QueueManager()) {

            try {

                var queue = new RedisStreamQueue("test", "q", Duration.ofMillis(150), manager.getSerializer(),
                        new JedisClientAdapter(redis), prefix, "group", "node", 1, true);
                queue.push("q", JobPayload.builder().handler("test").metadata("custom", "kept").build()).jobIdOrThrow();
                Job original = queue.pop("q");
                redis.set(delayed, "wrong-type");
                assertThrows(JedisDataException.class, () -> original.release(Duration.ofSeconds(1)));
                assertFalse(original.isReleased());
                assertEquals(1, redis.xlen(stream));
                assertEquals(1, redis.xpending(stream, "group").getTotal());
                redis.del(delayed);

                original.release(Duration.ofMillis(10));
                assertEquals(0, redis.xlen(stream));
                assertEquals(1, redis.zcard(delayed));
                Thread.sleep(30);
                Job retry = queue.pop("q");
                assertEquals(2, retry.attempts());
                assertEquals("kept", retry.getPayload().getMetadata().get("custom"));

                Thread.sleep(200);
                Job reclaimed = queue.pop("q");
                assertEquals(3, reclaimed.attempts());
                assertThrows(QueueException.class, retry::delete);
                assertThrows(QueueException.class, retry::release);
                assertEquals(1, redis.xpending(stream, "group").getTotal());

                reclaimed.release();
                Job last = queue.pop("q");
                assertEquals(4, last.attempts());
                last.delete();
                assertEquals(0, redis.xlen(stream));

            } finally {
                redis.del(stream, delayed);
            }

        }

    }
}
