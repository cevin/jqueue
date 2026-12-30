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
class RedisStreamQueueTest {

    @Mock
    private RedisClientAdapter clientAdapter;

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

            JobPayload payload = JobPayload.builder().id("s1").connection("redis-stream").queue("jobs").handler("demo").data("hello").build();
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
            when(clientAdapter.evalLong(RedisLuaScripts.STREAM_DELIVERIES, List.of("app:jobs:stream"),
                    List.of("grp-a", entryId, "node-1"))).thenReturn(1L);

            Job job = queue.pop("jobs");
            assertNotNull(job);
            assertEquals(entryId, job.getJobId());
            assertEquals(1, job.attempts());

            // Second immediate pop within migrateIntervalMillis must NOT re-run migration Lua
            queue.pop("jobs");
            verify(clientAdapter, times(1)).evalLong(eq(RedisLuaScripts.MIGRATE_EXPIRED_TO_STREAM), anyList(), anyList());

            queue.pop("other");
            verify(clientAdapter).evalLong(eq(RedisLuaScripts.MIGRATE_EXPIRED_TO_STREAM),
                    eq(List.of("app:other:delayed", "app:other:stream")), anyList());

            when(clientAdapter.evalLong(RedisLuaScripts.FINISH_STREAM_ENTRY, List.of("app:jobs:stream"),
                    List.of("grp-a", entryId, "node-1", "1", "1"))).thenReturn(1L);
            job.delete();
            assertTrue(job.isDeleted());

            when(clientAdapter.xlen("app:jobs:stream")).thenReturn(3L);
            when(clientAdapter.zcard("app:jobs:delayed")).thenReturn(2L);
            assertEquals(5L, queue.size("jobs"));
        }
    }
}
