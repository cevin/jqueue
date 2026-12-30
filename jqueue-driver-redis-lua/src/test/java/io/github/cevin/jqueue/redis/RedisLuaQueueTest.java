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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RedisLuaQueueTest {

    @Mock
    private RedisClientAdapter clientAdapter;

    @Test
    void borrowsDefaultAdapterUnlessAnAddressIsConfigured() {

        try (QueueManager manager = new QueueManager()) {

            manager.registerProvider(new RedisLuaQueueServiceProvider(clientAdapter));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("shared", "redis-lua").build());
            manager.addConnectionConfig(QueueConnectionConfig.builder("custom", "redis-lua")
                    .option("host", "127.0.0.1").build());
            assertSame(clientAdapter, manager.connection("shared").unwrap(RedisLuaQueue.class).getClient());
            assertNotSame(clientAdapter, manager.connection("custom").unwrap(RedisLuaQueue.class).getClient());

        }

        verify(clientAdapter, never()).close();

    }

    @Test
    void throttlesEachQueueIndependentlyOnTheSameConnection() {

        try (QueueManager manager = new QueueManager()) {

            RedisLuaQueue queue = new RedisLuaQueue("redis", "a", Duration.ofSeconds(90),
                    manager.getSerializer(), clientAdapter, "app:", 60_000);
            queue.pop(null);
            queue.pop("a");
            queue.pop("b");

            for (String name : List.of("app:a", "app:b")) {
                verify(clientAdapter).evalLong(eq(RedisLuaScripts.MIGRATE_EXPIRED_TO_LIST),
                        eq(List.of(name + ":delayed", name)), anyList());
                verify(clientAdapter).evalLong(eq(RedisLuaScripts.MIGRATE_EXPIRED_TO_LIST),
                        eq(List.of(name + ":reserved", name)), anyList());
            }

        }

    }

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
}
