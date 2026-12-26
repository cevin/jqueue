package io.github.cevin.jqueue.core;

import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.queue.Queue;

import io.github.cevin.jqueue.core.admin.QueueAdmin;
import io.github.cevin.jqueue.core.admin.WorkerState;
import io.github.cevin.jqueue.core.consumer.JobMiddleware;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.consumer.WithoutOverlappingMiddleware;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.event.QueueLogEvent;
import io.github.cevin.jqueue.core.flow.JobBatch;
import io.github.cevin.jqueue.core.lock.InMemoryJobLockProvider;
import io.github.cevin.jqueue.core.lock.JobLockProvider;
import io.github.cevin.jqueue.core.worker.QueueWorker;
import io.github.cevin.jqueue.core.worker.WorkerOptions;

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
            manager.setJobLockProvider(new InMemoryJobLockProvider());
            manager.getConsumerRegistry().register("sync-user", (payload, ctx) -> {});

            var res1 = manager.dispatcher()
                    .dispatch("sync-user", "u1")
                    .unique("user:u1", Duration.ofMinutes(1))
                    .send();
            var res2 = manager.dispatcher()
                    .dispatch("sync-user", "u1")
                    .unique("user:u1", Duration.ofMinutes(1))
                    .send();

            assertTrue(res1.isSuccess());
            assertNotNull(res1.jobId());
            assertFalse(res2.isSuccess());
            assertEquals(io.github.cevin.jqueue.core.job.DispatchResult.Status.LOCKED, res2.status());
            assertFalse(res2.hasException());
            assertEquals(1L, manager.connection("memory").size("default"));

            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());

            // Lock released after completion -> can enqueue again
            var res3 = manager.dispatcher()
                    .dispatch("sync-user", "u1")
                    .unique("user:u1", Duration.ofMinutes(1))
                    .send();
            assertTrue(res3.isSuccess());
            assertNotNull(res3.jobId());
        }
    }

    @Test
    void withoutOverlappingMiddlewareSkipsOrReleasesWhenLocked() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            List<String> executed = new ArrayList<>();
            JobLockProvider lock = new InMemoryJobLockProvider();
            manager.setJobLockProvider(lock);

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
            assertEquals(WorkerState.STOPPED, admin.getWorkerSnapshots().get(0).state());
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

    @Test
    void logInterceptorReceivesContextAndCanSuppressOrThrowSafely() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            List<QueueLogEvent> captured = new ArrayList<>();

            manager.addInterceptor(new QueueInterceptor() {
                @Override
                public boolean onLog(QueueLogEvent event) {
                    captured.add(event);
                    return QueueLogEvent.Category.JOB_FAILED_ATTEMPT != event.category();
                }
            });
            // Buggy log interceptor must never crash worker execution
            manager.addInterceptor(new QueueInterceptor() {
                @Override
                public boolean onLog(QueueLogEvent event) {
                    throw new RuntimeException("log hook boom");
                }
            });
            // Buggy onDispatched interceptor must be logged via onLog and never fail dispatch
            manager.addInterceptor(new QueueInterceptor() {
                @Override
                public void onDispatched(io.github.cevin.jqueue.core.event.QueueEvent event) {
                    throw new RuntimeException("dispatched hook boom");
                }
            });

            manager.getConsumerRegistry().register("flaky-log", (p, ctx) -> {
                throw new IllegalStateException("expected fail");
            });

            var sent = manager.dispatcher().dispatch("flaky-log", "body").maxTries(1).send();
            assertTrue(sent.isSuccess());
            assertNotNull(sent.jobId());
            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());

            assertFalse(captured.isEmpty());
            QueueLogEvent dispatchedError = captured.stream()
                    .filter(e -> QueueLogEvent.Category.INTERCEPTOR_ERROR == e.category())
                    .findFirst()
                    .orElseThrow();
            assertEquals(QueueLogEvent.Level.ERROR, dispatchedError.level());
            assertTrue(dispatchedError.message().contains("onDispatched"));

            QueueLogEvent attemptLog = captured.stream()
                    .filter(e -> QueueLogEvent.Category.JOB_FAILED_ATTEMPT == e.category())
                    .findFirst()
                    .orElseThrow();
            assertEquals(QueueLogEvent.Level.WARN, attemptLog.level());
            assertEquals("job.failed.attempt", attemptLog.category().code());
            assertEquals("memory", attemptLog.connectionName());
            assertEquals("default", attemptLog.queueName());
            assertEquals("flaky-log", attemptLog.handlerName());
            assertEquals(1, attemptLog.attempt());
            assertFalse(attemptLog.includeStackTrace());
            assertNotNull(attemptLog.error());
            assertEquals(1, manager.admin().listFailedJobs().size());
        }
    }

    @Test
    void customWorkerExecutorFactorySupportsSharedNonManagedPool() {
        java.util.concurrent.ExecutorService shared = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (QueueManager manager = new QueueManager()) {
            AtomicBoolean factoryUsed = new AtomicBoolean(false);
            manager.setWorkerExecutorFactory(new io.github.cevin.jqueue.core.worker.WorkerExecutorFactory() {
                @Override
                public java.util.concurrent.ExecutorService create(String conn, String queue, int concurrency) {
                    factoryUsed.set(true);
                    return shared;
                }

                @Override
                public boolean isShutdownManaged() {
                    return false;
                }
            });

            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            worker.start();
            assertTrue(factoryUsed.get());
            worker.stop();
            assertFalse(shared.isShutdown());
        } finally {
            shared.shutdownNow();
        }
    }

    @Test
    void dispatchResultDistinguishesNullFailureFromThrownException() {
        try (QueueManager manager = new QueueManager()) {
            manager.addConnector("null-fail", (config) -> new io.github.cevin.jqueue.core.queue.AbstractQueue(
                    config.getName(), config.getDefaultQueue(), manager.getSerializer()) {
                @Override
                protected String doPush(String queue, io.github.cevin.jqueue.core.job.JobPayload payload) {
                    return null; // User caught exception and returned null
                }

                @Override
                public String pushRaw(String queue, String rawPayload) {
                    return null;
                }

                @Override
                protected String doLater(String queue, Duration delay, io.github.cevin.jqueue.core.job.JobPayload payload) {
                    return null;
                }

                @Override
                protected io.github.cevin.jqueue.core.job.Job doPop(String queue) {
                    return null;
                }

                @Override
                public long size(String queue) {
                    return 0L;
                }
            });
            manager.addConnector("throw-fail", (config) -> new io.github.cevin.jqueue.core.queue.AbstractQueue(
                    config.getName(), config.getDefaultQueue(), manager.getSerializer()) {
                @Override
                protected String doPush(String queue, io.github.cevin.jqueue.core.job.JobPayload payload) {
                    throw new IllegalStateException("db down");
                }

                @Override
                public String pushRaw(String queue, String rawPayload) {
                    throw new IllegalStateException("db down");
                }

                @Override
                protected String doLater(String queue, Duration delay, io.github.cevin.jqueue.core.job.JobPayload payload) {
                    throw new IllegalStateException("db down");
                }

                @Override
                protected io.github.cevin.jqueue.core.job.Job doPop(String queue) {
                    return null;
                }

                @Override
                public long size(String queue) {
                    return 0L;
                }
            });
            manager.addConnectionConfig(io.github.cevin.jqueue.core.queue.QueueConnectionConfig.builder("nullConn", "null-fail").build());
            manager.addConnectionConfig(io.github.cevin.jqueue.core.queue.QueueConnectionConfig.builder("throwConn", "throw-fail").build());

            var nullRes = manager.dispatcher().dispatch("h", "x").onConnection("nullConn").send();
            assertFalse(nullRes.isSuccess());
            assertFalse(nullRes.hasException());
            assertNull(nullRes.exception());
            assertNull(nullRes.jobId());

            var throwRes = manager.dispatcher().dispatch("h", "x").onConnection("throwConn").send();
            assertFalse(throwRes.isSuccess());
            assertTrue(throwRes.hasException());
            assertInstanceOf(IllegalStateException.class, throwRes.exception());
            assertEquals("db down", throwRes.exception().getMessage());

            assertThrows(QueueException.class,
                    () -> manager.dispatcher().dispatch("h", "x").onConnection("nullConn").sendOrException());

            IllegalStateException rethrown = assertThrows(IllegalStateException.class,
                    () -> manager.dispatcher().dispatch("h", "x").onConnection("throwConn").sendOrException());
            assertEquals("db down", rethrown.getMessage());

            manager.setDefaultConnection("memory");
            var okRes = manager.dispatcher().dispatch("h", "x").onConnection("memory").sendOrException();
            assertTrue(okRes.isSuccess());
            assertNotNull(okRes.jobId());
        }
    }

    @Test
    void onDispatchingExceptionReturnsFailedResultAndReleasesUniqueLock() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            manager.setJobLockProvider(new InMemoryJobLockProvider());
            AtomicBoolean throwOnDispatch = new AtomicBoolean(true);
            manager.addInterceptor(new QueueInterceptor() {
                @Override
                public boolean onDispatching(io.github.cevin.jqueue.core.event.QueueEvent event) {
                    if (throwOnDispatch.get()) {
                        throw new IllegalArgumentException("interceptor boom");
                    }
                    return true;
                }
            });

            var failed = manager.dispatcher()
                    .dispatch("h", "x")
                    .unique("u-key", Duration.ofMinutes(5))
                    .send();
            assertFalse(failed.isSuccess());
            assertTrue(failed.hasException());
            assertInstanceOf(IllegalArgumentException.class, failed.exception());

            // Lock must have been released so a retry succeeds
            throwOnDispatch.set(false);
            var ok = manager.dispatcher()
                    .dispatch("h", "x")
                    .unique("u-key", Duration.ofMinutes(5))
                    .send();
            assertTrue(ok.isSuccess());
        }
    }

    @Test
    void validateConfigurationsRejectsMissingDefaultOrUnknownDriver() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("missing");
            assertThrows(QueueException.class, () -> manager.validateConfigurations());

            manager.setDefaultConnection("memory");
            manager.addConnectionConfig(io.github.cevin.jqueue.core.queue.QueueConnectionConfig.builder("bad", "unknown-driver").build());
            assertThrows(QueueException.class, () -> manager.validateConfigurations());
        }
    }

    @Test
    void uniqueLockRequiresConfiguredProviderAndPrefersConnectionOverGlobal() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");

            // 1) Neither global nor connection lock configured -> isSuccess() == false
            var noLockRes = manager.dispatcher()
                    .dispatch("h", "x")
                    .unique("k-none", Duration.ofMinutes(1))
                    .send();
            assertFalse(noLockRes.isSuccess());
            assertEquals(io.github.cevin.jqueue.core.job.DispatchResult.Status.FAILED, noLockRes.status());
            assertTrue(noLockRes.hasException());

            // 2) Global lock configured -> connection without its own lock falls back to global
            InMemoryJobLockProvider globalLock = new InMemoryJobLockProvider();
            manager.setJobLockProvider(globalLock);
            var globalRes = manager.dispatcher()
                    .dispatch("h", "x")
                    .unique("k-global", Duration.ofMinutes(1))
                    .send();
            assertTrue(globalRes.isSuccess());
            assertTrue(globalLock.isConflict("unique:k-global"));

            // 3) Per-connection lock overrides global lock
            InMemoryJobLockProvider connLock = new InMemoryJobLockProvider();
            manager.addConnectionConfig(io.github.cevin.jqueue.core.queue.QueueConnectionConfig.builder("mem-custom", "memory")
                    .option("lockProvider", connLock)
                    .build());
            var connRes = manager.dispatcher()
                    .dispatch("h", "x")
                    .onConnection("mem-custom")
                    .unique("k-conn", Duration.ofMinutes(1))
                    .send();
            assertTrue(connRes.isSuccess());
            assertTrue(connLock.isConflict("unique:k-conn"));
            assertFalse(globalLock.isConflict("unique:k-conn"));

            // 4) Invalid connection lockProviderClass fails validateConfigurations()
            manager.addConnectionConfig(io.github.cevin.jqueue.core.queue.QueueConnectionConfig.builder("mem-bad-lock", "memory")
                    .option("lockProviderClass", "java.lang.String")
                    .build());
            assertThrows(QueueException.class, () -> manager.validateConfigurations());
        }
    }
}
