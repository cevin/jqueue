package io.github.cevin.jqueue.redis;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class RedisQueueTest {

    @Mock
    private RedisClientAdapter clientAdapter;

    @Test
    void luaDriverPushesPopsReleasesAndDeletes() {
        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new RedisLuaQueueServiceProvider(clientAdapter));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("redis-lua", "redis-lua")
                    .option("prefix", "app:")
                    .option("migrateIntervalMillis", 0L)
                    .build());

            Queue queue = manager.connection("redis-lua");
            assertInstanceOf(RedisLuaQueue.class, queue);

            JobPayload payload = JobPayload.builder().id("j1").handler("demo").data("hi").build();
            String raw = manager.getSerializer().serializePayload(payload);

            assertEquals("j1", queue.push("emails", payload).jobId());
            verify(clientAdapter).rpush(eq("app:emails"), anyString());

            queue.later("emails", Duration.ofSeconds(15), payload);
            verify(clientAdapter).zadd(eq("app:emails:delayed"), anyDouble(), anyString());

            when(clientAdapter.evalLong(eq(RedisLuaScripts.MIGRATE_EXPIRED_TO_LIST), anyList(), anyList())).thenReturn(0L);
            when(clientAdapter.evalList(eq(RedisLuaScripts.POP_AND_RESERVE), anyList(), anyList()))
                    .thenReturn(List.of(raw, "2"));

            Job job = queue.pop("emails");
            assertNotNull(job);
            assertEquals("j1", job.getJobId());
            assertEquals(2, job.attempts());

            job.delete();
            verify(clientAdapter).evalLong(eq(RedisLuaScripts.DELETE_RESERVED),
                    eq(List.of("app:emails:reserved", "app:emails:attempts")),
                    eq(List.of(raw)));

            when(clientAdapter.evalLong(eq(RedisLuaScripts.SIZE), anyList(), anyList())).thenReturn(5L);
            assertEquals(5L, queue.size("emails"));
        }
    }

    @Test
    void streamDriverPushesReadsAcksAndThrottlesDelayedMigration() {
        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new RedisStreamQueueServiceProvider(clientAdapter));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("redis-stream", "redis-stream")
                    .option("prefix", "app:")
                    .option("consumerGroup", "grp-a")
                    .option("consumerName", "node-1")
                    .option("blockMillis", 0L)
                    .option("migrateIntervalMillis", 60_000L)
                    .build());

            Queue queue = manager.connection("redis-stream");
            assertInstanceOf(RedisStreamQueue.class, queue);

            JobPayload payload = JobPayload.builder().id("s1").queue("jobs").handler("demo").data("hello").build();
            String raw = manager.getSerializer().serializePayload(payload);
            String entryId = "1700000000000-0";

            when(clientAdapter.xadd("app:jobs:stream", RedisStreamQueue.PAYLOAD_FIELD, raw)).thenReturn(entryId);
            assertEquals(entryId, queue.push("jobs", payload).jobId());
            verify(clientAdapter).xgroupCreate("app:jobs:stream", "grp-a", "0-0", true);

            queue.later("jobs", Duration.ofSeconds(10), payload);
            verify(clientAdapter).zadd(eq("app:jobs:delayed"), anyDouble(), anyString());

            when(clientAdapter.evalLong(eq(RedisLuaScripts.MIGRATE_EXPIRED_TO_STREAM), anyList(), anyList())).thenReturn(0L);
            when(clientAdapter.claimExpired(eq("app:jobs:stream"), eq("grp-a"), eq("node-1"), anyLong())).thenReturn(null);
            when(clientAdapter.xreadGroup("grp-a", "node-1", "app:jobs:stream", 1, 0L))
                    .thenReturn(List.of(new RedisClientAdapter.StreamMessage(
                            entryId, Map.of(RedisStreamQueue.PAYLOAD_FIELD, raw)
                    )));
            when(clientAdapter.xpendingDeliveryCount("app:jobs:stream", "grp-a", entryId, "node-1")).thenReturn(null);
            when(clientAdapter.hincrBy("app:jobs:attempts", "s1", 1L)).thenReturn(1L);

            Job job = queue.pop("jobs");
            assertNotNull(job);
            assertEquals(entryId, job.getJobId());
            assertEquals(1, job.attempts());

            // Second immediate pop within migrateIntervalMillis must NOT re-run migration Lua
            queue.pop("jobs");
            verify(clientAdapter, times(1)).evalLong(eq(RedisLuaScripts.MIGRATE_EXPIRED_TO_STREAM), anyList(), anyList());

            job.delete();
            verify(clientAdapter).xack("app:jobs:stream", "grp-a", entryId);
            verify(clientAdapter).xdel("app:jobs:stream", entryId);

            when(clientAdapter.xlen("app:jobs:stream")).thenReturn(3L);
            when(clientAdapter.zcard("app:jobs:delayed")).thenReturn(2L);
            assertEquals(5L, queue.size("jobs"));
        }
    }

    @Test
    void redisDelayedJobStoreStoresAndAtomicallyClaimsDue() {
        RedisDelayedJobStore store = new RedisDelayedJobStore(clientAdapter, "delay:");
        store.store("orders", "{\"id\":\"1\"}", 1000L);
        verify(clientAdapter).zadd("delay:orders", 1000.0d, "{\"id\":\"1\"}");

        when(clientAdapter.evalList(eq(RedisLuaScripts.CLAIM_DUE_DELAYED), eq(List.of("delay:orders")), eq(List.of("1001", "50"))))
                .thenReturn(List.of("{\"id\":\"1\"}"));

        List<String> claimed = store.claimDue("orders", 1001L, 50);
        assertEquals(List.of("{\"id\":\"1\"}"), claimed);

        when(clientAdapter.zcard("delay:orders")).thenReturn(0L);
        assertEquals(0L, store.count("orders"));
    }

    @Test
    void redisJobLockProviderChecksConflictAcquiresAndReleases() {
        RedisJobLockProvider lockProvider = new RedisJobLockProvider(clientAdapter, "lock:");
        when(clientAdapter.exists("lock:job:1")).thenReturn(false, true);
        when(clientAdapter.setIfAbsent("lock:job:1", "1", 5000L)).thenReturn(true, false);

        assertFalse(lockProvider.isConflict("job:1"));
        assertTrue(lockProvider.acquire("job:1", Duration.ofSeconds(5)));
        assertTrue(lockProvider.isConflict("job:1"));
        assertFalse(lockProvider.acquire("job:1", Duration.ofSeconds(5)));

        lockProvider.release("job:1");
        verify(clientAdapter).deleteKey("lock:job:1");
    }
}
