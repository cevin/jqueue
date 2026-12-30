package io.github.cevin.jqueue.sync;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.flow.JobBatch;
import io.github.cevin.jqueue.core.job.DispatchResult;
import io.github.cevin.jqueue.core.lock.InMemoryJobLockProvider;
import io.github.cevin.jqueue.core.worker.WorkerOptions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SyncQueueTest {

    @Test
    void runsChainInOrderOnCallingThreadAndStopsOnFailure() {

        try (QueueManager manager = new QueueManager()) {

            Thread caller = Thread.currentThread();
            List<String> calls = new ArrayList<>();
            var registry = manager.getConsumerRegistry();
            registry.<String>register("step", (data, ctx) -> {
                assertSame(caller, Thread.currentThread());
                calls.add(data);
            });
            var failure = new IllegalStateException("broken");
            registry.register("bad", (data, ctx) -> { throw failure; });

            DispatchResult result = manager.chain().then("step", "one").then("step", "two").dispatch();
            assertTrue(result.isSuccess());
            assertEquals(List.of("one", "two"), calls);

            result = manager.chain().then("bad", "x").then("step", "skipped").onCatch("step").dispatch();
            assertSame(failure, result.exception());
            assertEquals(List.of("one", "two", "broken"), calls);
            assertEquals(1, manager.getFailedJobProvider().all().size());
            assertTrue(manager.getManagedWorkers().isEmpty());

        }

    }

    @Test
    void finishesSuccessfulAndFailedBatchesBeforeReturning() {

        try (QueueManager manager = new QueueManager()) {

            List<String> calls = new ArrayList<>();
            var registry = manager.getConsumerRegistry();
            registry.register("ok", (data, ctx) -> calls.add("ok"));
            registry.register("bad", (data, ctx) -> { throw new IllegalArgumentException("failed"); });
            registry.register("then", (data, ctx) -> calls.add("then"));
            registry.register("catch", (data, ctx) -> calls.add("catch"));
            registry.register("finally", (data, ctx) -> calls.add("finally"));

            JobBatch success = manager.batch().add("ok", "first").add("ok", "second")
                    .then("then").onCatch("catch").onFinally("finally").dispatch();
            assertTrue(success.finished());
            assertEquals(0, success.pendingJobs());
            assertEquals(List.of("ok", "ok", "then", "finally"), calls);

            calls.clear();
            JobBatch failed = manager.batch().add("bad", "first").add("ok", "second")
                    .then("then").onCatch("catch").onFinally("finally").dispatch();
            assertTrue(failed.finished());
            assertEquals(1, failed.failedJobs());
            assertEquals(0, manager.admin().findBatch(failed.id()).orElseThrow().pendingJobs());
            assertEquals(List.of("catch", "ok", "finally"), calls);

        }

    }

    @Test
    void releasesUniqueLockExactlyOnceOnSuccessAndFailure() {

        try (QueueManager manager = new QueueManager()) {

            List<String> releases = new ArrayList<>();
            manager.setJobLockProvider(new InMemoryJobLockProvider() {
                @Override
                public void release(String key, String token) {

                    releases.add(key);
                    super.release(key, token);

                }
            });
            manager.getConsumerRegistry().register("ok", (data, ctx) -> {});
            manager.getConsumerRegistry().register("bad", (data, ctx) -> { throw new IllegalStateException("broken"); });

            for (String handler : List.of("ok", "ok", "bad", "ok")) {
                DispatchResult result = manager.dispatcher().dispatch(handler, "payload")
                        .unique("key", Duration.ofMinutes(1)).send();
                assertEquals(handler.equals("ok") ? DispatchResult.Status.ENQUEUED : DispatchResult.Status.FAILED,
                        result.status());
            }

            assertEquals(java.util.Collections.nCopies(4, "unique:sync.default:key"), releases);

        }

    }

    @Test
    void advancesFromSyncToMemoryAndBackWithoutStartingBackgroundWorkers() {

        try (QueueManager manager = new QueueManager()) {

            List<String> calls = new ArrayList<>();
            manager.getConsumerRegistry().register("step", (data, ctx) -> calls.add(ctx.getConnectionName()));

            manager.chain().onConnection("sync")
                    .then("step", "one")
                    .then("step", "two", "memory", "other")
                    .then("step", "three")
                    .dispatch().jobIdOrThrow();
            assertEquals(List.of("sync"), calls);

            assertTrue(manager.createWorker("memory", "other", WorkerOptions.defaults()).runNextJob());
            assertEquals(List.of("sync", "memory", "sync"), calls);

        }

    }

    @Test
    void explicitFailureEndsTheBatchOnceAndRunsItsCallbacks() {

        try (QueueManager manager = new QueueManager()) {

            List<String> calls = new ArrayList<>();
            var registry = manager.getConsumerRegistry();
            registry.register("reject", (data, ctx) -> ctx.fail(new IllegalStateException("rejected")));
            registry.register("catch", (data, ctx) -> calls.add("catch"));
            registry.register("finally", (data, ctx) -> calls.add("finally"));

            JobBatch batch = manager.batch().add("reject", "x").onCatch("catch").onFinally("finally").dispatch();
            assertTrue(batch.finished());
            assertEquals(1, batch.failedJobs());
            assertEquals(1, manager.getFailedJobProvider().all().size());
            assertEquals(List.of("catch", "finally"), calls);

        }

    }

    @Test
    void missingHandlerNotifiesBatchFailure() {

        try (QueueManager manager = new QueueManager()) {

            JobBatch batch = manager.batch().add("missing", "x").dispatch();
            assertTrue(batch.finished());
            assertEquals(1, batch.failedJobs());
            assertEquals(1, manager.getFailedJobProvider().all().size());

        }

    }
}
