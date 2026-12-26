package io.github.cevin.jqueue.core;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class QueueAdvancedFeaturesTest {

    @Test
    void uniqueJobPreventsDuplicateDispatchAndReleasesAfterSuccess() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            manager.getConsumerRegistry().register("sync-user", (payload, ctx) -> {});

            String id1 = manager.dispatcher()
                    .dispatch("sync-user", "u1")
                    .unique("user:u1", Duration.ofMinutes(1))
                    .send();
            String id2 = manager.dispatcher()
                    .dispatch("sync-user", "u1")
                    .unique("user:u1", Duration.ofMinutes(1))
                    .send();

            assertNotNull(id1);
            assertNull(id2, "Duplicate unique job must be suppressed");
            assertEquals(1L, manager.connection("memory").size("default"));

            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());

            // Lock released after completion -> can enqueue again
            String id3 = manager.dispatcher()
                    .dispatch("sync-user", "u1")
                    .unique("user:u1", Duration.ofMinutes(1))
                    .send();
            assertNotNull(id3);
        }
    }

    @Test
    void withoutOverlappingMiddlewareSkipsOrReleasesWhenLocked() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            List<String> executed = new ArrayList<>();
            JobLockProvider lock = manager.getJobLockProvider();

            manager.getConsumerRegistry().register(new QueueConsumer<String>() {
                @Override
                public String handlerName() {
                    return "exclusive";
                }

                @Override
                public List<JobMiddleware> middleware() {
                    return List.of(WithoutOverlappingMiddleware.skipOnConflict(
                            lock, ctx -> "account-1", Duration.ofMinutes(1)
                    ));
                }

                @Override
                public void handle(String payload, JobContext ctx) {
                    executed.add(payload);
                }
            });

            // Simulate another worker holding the lock
            assertTrue(lock.acquire("overlap:account-1", Duration.ofMinutes(1)));
            manager.dispatcher().dispatch("exclusive", "skipped").send();
            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());
            assertTrue(executed.isEmpty());

            // Release lock -> job executes normally
            lock.release("overlap:account-1");
            manager.dispatcher().dispatch("exclusive", "ran").send();
            assertTrue(worker.runNextJob());
            assertEquals(List.of("ran"), executed);
        }
    }

    @Test
    void afterCommitDefersDispatchUntilTransactionCommits() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            List<Runnable> pending = new ArrayList<>();
            manager.setTransactionSupport(pending::add);

            manager.dispatcher()
                    .dispatch("order", "123")
                    .afterCommit()
                    .send();

            assertEquals(0L, manager.connection("memory").size("default"));
            assertEquals(1, pending.size());

            pending.forEach(Runnable::run);
            assertEquals(1L, manager.connection("memory").size("default"));
        }
    }

    @Test
    void jobChainRunsSequentiallyAndTriggersCatchOnFailure() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            List<String> trace = new ArrayList<>();

            manager.getConsumerRegistry().register("step1", (p, ctx) -> trace.add("step1:" + p));
            manager.getConsumerRegistry().register("step2", (p, ctx) -> trace.add("step2:" + p));
            manager.getConsumerRegistry().register("step3", (p, ctx) -> trace.add("step3:" + p));
            manager.getConsumerRegistry().register("fail-step", (p, ctx) -> {
                trace.add("fail-step:" + p);
                throw new IllegalStateException("chain boom");
            });
            manager.getConsumerRegistry().register("chain-catch", (p, ctx) -> trace.add("catch:" + p));

            manager.chain()
                    .then("step1", "a")
                    .then("step2", "b")
                    .then("step3", "c")
                    .dispatch();

            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.builder().maxTries(1).build());
            assertTrue(worker.runNextJob());
            assertTrue(worker.runNextJob());
            assertTrue(worker.runNextJob());
            assertFalse(worker.runNextJob());
            assertEquals(List.of("step1:a", "step2:b", "step3:c"), trace);

            trace.clear();
            manager.chain()
                    .then("fail-step", "x")
                    .then("step2", "never")
                    .onCatch("chain-catch")
                    .dispatch();
            // Override maxTries via queue default? Set explicitly via worker maxTries=1: fail-step uses payload maxTries=3
            assertTrue(worker.runNextJob()); // attempt 1
            assertTrue(worker.runNextJob()); // attempt 2
            assertTrue(worker.runNextJob()); // attempt 3 -> fails & triggers catch
            assertTrue(worker.runNextJob()); // runs chain-catch
            assertTrue(trace.contains("catch:chain boom"));
            assertFalse(trace.contains("step2:never"));
        }
    }

    @Test
    void jobBatchTracksProgressAndFiresCallbacks() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            AtomicBoolean thenCalled = new AtomicBoolean();
            AtomicBoolean finallyCalled = new AtomicBoolean();

            manager.getConsumerRegistry().register("work", (p, ctx) -> {});
            manager.getConsumerRegistry().register("batch-then", (p, ctx) -> thenCalled.set(true));
            manager.getConsumerRegistry().register("batch-finally", (p, ctx) -> finallyCalled.set(true));

            JobBatch batch = manager.batch()
                    .name("import-users")
                    .add("work", "1")
                    .add("work", "2")
                    .then("batch-then")
                    .onFinally("batch-finally")
                    .dispatch();

            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());
            JobBatch mid = manager.admin().findBatch(batch.id()).orElseThrow();
            assertEquals(50, mid.progressPercent());
            assertFalse(mid.finished());

            assertTrue(worker.runNextJob());
            JobBatch done = manager.admin().findBatch(batch.id()).orElseThrow();
            assertEquals(100, done.progressPercent());
            assertTrue(done.finished());

            // Drain callback jobs
            assertTrue(worker.runNextJob());
            assertTrue(worker.runNextJob());
            assertTrue(thenCalled.get());
            assertTrue(finallyCalled.get());
        }
    }

    @Test
    void queueAdminInspectsWorkersRetriesFailedJobsAndControlsPauseResume() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            AtomicBoolean shouldFail = new AtomicBoolean(true);
            List<String> handled = new ArrayList<>();

            manager.getConsumerRegistry().register("task", (p, ctx) -> {
                if (shouldFail.get()) {
                    throw new IllegalStateException("down");
                }
                handled.add(String.valueOf(p));
            });

            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            QueueAdmin admin = manager.admin();

            manager.dispatcher().dispatch("task", "payload-1").maxTries(1).send();
            assertEquals(1L, admin.getQueueSize("memory", "default").size());

            assertTrue(worker.runNextJob());
            assertEquals(1, admin.listFailedJobs().size());
            assertEquals(1, admin.getWorkerSnapshots().get(0).failedJobs());

            assertTrue(admin.pauseWorker("memory", "default"));
            assertTrue(worker.isPaused());
            assertTrue(admin.resumeWorker("memory", "default"));
            assertFalse(worker.isPaused());

            // Retry failed job after recovery
            shouldFail.set(false);
            assertEquals(1, admin.retryAllFailedJobs());
            assertEquals(0, admin.listFailedJobs().size());

            assertTrue(worker.runNextJob());
            assertEquals(List.of("payload-1"), handled);
            assertEquals(2, admin.getWorkerSnapshots().get(0).processedJobs());
        }
    }
}
