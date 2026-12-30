package io.github.cevin.jqueue.core;

import io.github.cevin.jqueue.core.consumer.JQueueJob;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.failed.FailedJobProvider;
import io.github.cevin.jqueue.core.failed.InMemoryFailedJobProvider;
import io.github.cevin.jqueue.core.failed.JobFailure;
import io.github.cevin.jqueue.core.failed.NoopFailedJobProvider;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.job.DispatchResult;
import io.github.cevin.jqueue.core.lock.LockOptions;
import io.github.cevin.jqueue.core.lock.LockStore;
import io.github.cevin.jqueue.core.worker.WorkerOptions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class JobPoliciesTest {

    public record Reject(String value) implements JQueueJob {

        @Override
        public FailedJobProvider failedJobProvider() {
            return new NoopFailedJobProvider();
        }

        @Override
        public void handle(JobContext context) {
            context.fail(new IllegalStateException(value));
        }
    }

    @Test
    void namedLockSurvivesRetryAndOldOwnerCannotUnlockNewDispatch() {

        try (QueueManager manager = new QueueManager().setDefaultConnection("memory")) {

            manager.locks().register("local", new LockStore("memory", null, null, null, null));
            manager.locks().defaults(new LockOptions("local", null, 60L));
            manager.locks().configure("memory", "default", new LockOptions(null, "billing", null));
            var lock = manager.locks().provider("memory", "local");
            List<String> tokens = new ArrayList<>();
            QueueConsumer<String> consumer = new QueueConsumer<>() {
                @Override
                public String uniqueKey(String value) {
                    return value;
                }

                @Override
                public void handle(String value, JobContext ctx) {

                    tokens.add(ctx.getJob().getPayload().getLock().token());

                    if (ctx.attempts() == 1) {
                        throw new IllegalStateException("retry");
                    }

                }
            };
            manager.getConsumerRegistry().register(consumer);
            var worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            manager.dispatcher().dispatch(consumer, "42").maxTries(2).sendOrException();
            assertTrue(worker.runNextJob());
            assertEquals(DispatchResult.Status.LOCKED, manager.dispatcher().dispatch(consumer, "42").send().status());
            assertTrue(worker.runNextJob());
            assertEquals(2, tokens.size());
            assertEquals(tokens.get(0), tokens.get(1));
            assertFalse(lock.isConflict("unique:billing:42"));

            manager.dispatcher().dispatch(consumer, "42").sendOrException();
            lock.release("unique:billing:42", tokens.get(0));
            assertTrue(lock.isConflict("unique:billing:42"));
            assertTrue(worker.runNextJob());
            assertFalse(lock.isConflict("unique:billing:42"));

        }

    }

    @Test
    void retryDecisionAndStorageRespectLocalOverrides() {

        try (QueueManager manager = new QueueManager().setDefaultConnection("memory")) {

            var local = new InMemoryFailedJobProvider();
            List<Boolean> terminal = new ArrayList<>();
            manager.getConsumerRegistry().register("fail", new QueueConsumer<String>() {
                @Override
                public Integer maxTries() {
                    return 2;
                }

                @Override
                public FailedJobProvider failedJobProvider() {
                    return local;
                }

                @Override
                public void handle(String data, JobContext ctx) {
                    throw new IllegalArgumentException(data);
                }

                @Override
                public void onFail(JobFailure failure) {
                    terminal.add(failure.lastAttempt());
                }
            });

            var worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            manager.dispatcher().dispatch("fail", "a").sendOrException();
            assertTrue(worker.runNextJob());
            assertTrue(worker.runNextJob());
            manager.dispatcher().dispatch("fail", "b").maxTries(1).sendOrException();
            assertTrue(worker.runNextJob());
            assertEquals(List.of(false, true, true), terminal);
            assertEquals(2, local.all().size());
            assertTrue(manager.getFailedJobProvider().all().isEmpty());

            manager.dispatcher().dispatch(new Reject("reject")).jobIdOrThrow();
            assertTrue(worker.runNextJob());
            assertEquals(3, worker.getFailedJobs());
            assertTrue(manager.getFailedJobProvider().all().isEmpty());

        }

    }

    @Test
    void initializationFailureUsesGlobalCallbackAndStops() {

        try (QueueManager manager = new QueueManager().setDefaultConnection("memory")) {

            List<JobFailure> failures = new ArrayList<>();
            manager.addInterceptor(new QueueInterceptor() {
                @Override
                public void onFail(JobFailure failure) {
                    failures.add(failure);
                }
            });
            manager.setJobInitializer(job -> { throw new IllegalStateException("missing bean"); });
            manager.dispatcher().dispatch(new Reject("init")).jobIdOrThrow();

            var worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());
            assertFalse(worker.runNextJob());
            assertEquals(1, failures.size());
            assertTrue(failures.get(0).preparationFailed());
            assertTrue(failures.get(0).lastAttempt());
            assertEquals(1, manager.getFailedJobProvider().all().size());

        }

    }
}
