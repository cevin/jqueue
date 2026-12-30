package io.github.cevin.jqueue.core;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.NamedQueueConnector;

import io.github.cevin.jqueue.core.consumer.JobMiddleware;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.consumer.JQueueJob;
import io.github.cevin.jqueue.core.event.QueueEvent;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.http.HttpTransport;
import io.github.cevin.jqueue.core.worker.QueueWorker;
import io.github.cevin.jqueue.core.worker.WorkerListener;
import io.github.cevin.jqueue.core.worker.WorkerOptions;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class QueueCoreTest {

    record EmailJob(String to, String subject) {
    }

    @Test
    void syncDriverExecutesConsumerImmediately() {
        try (QueueManager manager = new QueueManager()) {
            AtomicReference<EmailJob> received = new AtomicReference<>();
            QueueConsumer<EmailJob> consumer = new QueueConsumer<>() {
                @Override
                public Class<EmailJob> payloadType() {
                    return EmailJob.class;
                }

                @Override
                public void handle(EmailJob payload, JobContext context) {
                    received.set(payload);
                }
            };
            manager.getConsumerRegistry().register(consumer);

            manager.dispatcher()
                    .dispatch(consumer, new EmailJob("alice@example.com", "Hello"))
                    .onConnection("sync")
                    .send();

            assertNotNull(received.get());
            assertEquals("alice@example.com", received.get().to());
            assertEquals("Hello", received.get().subject());
        }
    }

    @Test
    void memoryDriverSupportsDelayedJobsRetriesAndFailedProvider() throws InterruptedException {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            AtomicInteger attempts = new AtomicInteger();
            AtomicReference<Throwable> failedHook = new AtomicReference<>();

            QueueConsumer<String> flakyConsumer = new QueueConsumer<>() {
                @Override
                public String handlerName() {
                    return "flaky";
                }

                @Override
                public String queue() {
                    return "emails";
                }

                @Override
                public Integer maxTries() {
                    return 2;
                }

                @Override
                public void handle(String payload, JobContext context) {
                    int current = attempts.incrementAndGet();
                    if (current == 1) {
                        throw new IllegalStateException("temporary failure");
                    }
                    if ("always-fail".equals(payload)) {
                        throw new IllegalStateException("permanent failure");
                    }
                }

                @Override
                public void onFailed(String payload, JobContext context, Throwable exception) {
                    failedHook.set(exception);
                }
            };
            manager.getConsumerRegistry().register(flakyConsumer);

            manager.dispatcher()
                    .dispatch("flaky", "ok-after-retry")
                    .onQueue("emails")
                    .maxTries(2)
                    .delay(Duration.ofMillis(80))
                    .send();

            QueueWorker worker = manager.createWorker("memory", "emails", WorkerOptions.builder()
                    .sleep(Duration.ofMillis(20))
                    .maxTries(2)
                    .build());

            // Not yet available
            assertFalse(worker.runNextJob());

            Thread.sleep(110);
            // Attempt 1 fails and releases back immediately
            assertTrue(worker.runNextJob());
            assertEquals(1, attempts.get());
            assertTrue(manager.getFailedJobProvider().all().isEmpty());

            // Attempt 2 succeeds and deletes the job
            assertTrue(worker.runNextJob());
            assertEquals(2, attempts.get());
            assertEquals(0L, manager.connection("memory").size("emails"));

            // Now push an always-fail job with maxTries=1
            manager.dispatcher()
                    .dispatch("flaky", "always-fail")
                    .onQueue("emails")
                    .maxTries(1)
                    .send();
            assertTrue(worker.runNextJob());
            assertEquals(1, manager.getFailedJobProvider().all().size());
            assertNotNull(failedHook.get());
        }
    }

    @Test
    void serviceProviderAndWorkerSubclassCanReplaceDefaultBehavior() {
        List<String> hookEvents = new ArrayList<>();
        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new QueueServiceProvider() {
                @Override
                public void register(QueueManager m) {
                    m.extend("custom-memory", config -> new io.github.cevin.jqueue.memory.MemoryQueue(
                            config.getName(), config.getDefaultQueue(), config.getRetryAfter(), m.getSerializer()
                    ) {
                        @Override
                        protected void afterPush(String queue, JobPayload payload, String jobId, Duration delay) {
                            hookEvents.add("pushed:" + queue);
                        }
                    });
                    m.setWorkerFactory((mgr, conn, q, opts) -> new QueueWorker(mgr, conn, q, opts) {
                        @Override
                        protected void beforeProcess(Job job) {
                            hookEvents.add("before:" + job.getJobId());
                            super.beforeProcess(job);
                        }
                    });
                }
            });
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("custom", "custom-memory").build());
            manager.getConsumerRegistry().register("echo", (payload, ctx) -> hookEvents.add("handled:" + payload));

            String jobId = manager.dispatcher()
                    .dispatch("echo", "ping")
                    .onConnection("custom")
                    .send()
                    .jobId();

            QueueWorker worker = manager.createWorker("custom", "default", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());

            assertEquals(List.of("pushed:default", "before:" + jobId, "handled:ping"), hookEvents);
        }
    }

    @Test
    void consumerLifecycleHooksMiddlewareShouldRetryAndBackoffScheduleWork() {
        List<String> trace = new ArrayList<>();
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            manager.getConsumerRegistry().addMiddleware((payload, ctx, next) -> {
                trace.add("global-mw:before");
                next.proceed();
                trace.add("global-mw:after");
            });

            QueueConsumer<String> consumer = new QueueConsumer<>() {
                @Override
                public String handlerName() {
                    return "hooked";
                }

                @Override
                public List<JobMiddleware> middleware() {
                    return List.of((payload, ctx, next) -> {
                        trace.add("job-mw:before");
                        next.proceed();
                        trace.add("job-mw:after");
                    });
                }

                @Override
                public List<Duration> backoffSchedule() {
                    return List.of(Duration.ofSeconds(1), Duration.ofSeconds(5), Duration.ofSeconds(10));
                }

                @Override
                public boolean shouldRetry(Throwable exception, int attempt) {
                    return !(exception instanceof IllegalArgumentException);
                }

                @Override
                public void onBefore(String payload, JobContext context) {
                    trace.add("onBefore:" + payload);
                    if ("skip".equals(payload)) {
                        context.delete();
                    }
                }

                @Override
                public void handle(String payload, JobContext context) {
                    trace.add("handle:" + payload);
                    if ("ignore-err".equals(payload)) {
                        throw new IllegalStateException("ignorable");
                    }
                    if ("fast-fail".equals(payload)) {
                        throw new IllegalArgumentException("bad-input");
                    }
                }

                @Override
                public void onSuccess(String payload, JobContext context) {
                    trace.add("onSuccess:" + payload);
                }

                @Override
                public void onException(String payload, JobContext context, Throwable ex) {
                    trace.add("onException:" + payload);
                    if ("ignore-err".equals(payload)) {
                        context.delete(); // autonomously ignore without retry/fail
                    }
                }

                @Override
                public void onFailed(String payload, JobContext context, Throwable ex) {
                    trace.add("onFailed:" + payload);
                }
            };
            manager.getConsumerRegistry().register(consumer);
            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.defaults());

            assertEquals(Duration.ofSeconds(1), consumer.retryBackoff(1, null));
            assertEquals(Duration.ofSeconds(5), consumer.retryBackoff(2, null));
            assertEquals(Duration.ofSeconds(10), consumer.retryBackoff(99, null));

            // 1) Normal success runs full middleware + onBefore + handle + onSuccess
            manager.dispatcher().dispatch("hooked", "ok").send();
            assertTrue(worker.runNextJob());
            assertTrue(trace.containsAll(List.of(
                    "global-mw:before", "job-mw:before", "onBefore:ok", "handle:ok",
                    "job-mw:after", "global-mw:after", "onSuccess:ok"
            )));

            // 2) onException calling context.delete() ignores failure without failed_jobs entry
            trace.clear();
            manager.dispatcher().dispatch("hooked", "ignore-err").maxTries(3).send();
            assertTrue(worker.runNextJob());
            assertTrue(trace.contains("onException:ignore-err"));
            assertFalse(trace.contains("onFailed:ignore-err"));
            assertEquals(0, manager.getFailedJobProvider().all().size());

            // 3) shouldRetry() == false fails fast on attempt 1 even with maxTries=5
            trace.clear();
            manager.dispatcher().dispatch("hooked", "fast-fail").maxTries(5).send();
            assertTrue(worker.runNextJob());
            assertTrue(trace.contains("onException:fast-fail"));
            assertTrue(trace.contains("onFailed:fast-fail"));
            assertEquals(1, manager.getFailedJobProvider().all().size());

            // 4) onBefore calling context.delete() skips handle()
            trace.clear();
            manager.dispatcher().dispatch("hooked", "skip").send();
            assertTrue(worker.runNextJob());
            assertTrue(trace.contains("onBefore:skip"));
            assertFalse(trace.contains("handle:skip"));
        }
    }

    public static class DynamicSampleConnector implements NamedQueueConnector {
        private final QueueManager manager;

        public DynamicSampleConnector(QueueManager manager) {
            this.manager = manager;
        }

        @Override
        public String driverName() {
            return "dynamic-sample";
        }

        @Override
        public Queue connect(QueueConnectionConfig config) {
            return new io.github.cevin.jqueue.memory.MemoryQueue(
                    config.getName(), config.getDefaultQueue(), config.getRetryAfter(), manager.getSerializer()
            );
        }
    }

    @Test
    void registersCustomDriverByClassNameAndNamedConnector() {
        try (QueueManager manager = new QueueManager()) {
            manager.registerDriverClass("cfg-driver", DynamicSampleConnector.class.getName());
            manager.addConnector(new DynamicSampleConnector(manager));
            manager.boot();

            manager.addConnectionConfig(QueueConnectionConfig.builder("c1", "cfg-driver").build());
            manager.addConnectionConfig(QueueConnectionConfig.builder("c2", "dynamic-sample").build());

            assertInstanceOf(io.github.cevin.jqueue.memory.MemoryQueue.class, manager.connection("c1"));
            assertInstanceOf(io.github.cevin.jqueue.memory.MemoryQueue.class, manager.connection("c2"));
        }
    }

    @Test
    void workerSurvivesTransientPopExceptionsAndBuggyListeners() throws Exception {
        java.util.concurrent.CountDownLatch recovered = new java.util.concurrent.CountDownLatch(1);
        AtomicInteger popCalls = new AtomicInteger();

        try (QueueManager manager = new QueueManager()) {
            manager.extend("flaky-driver", config -> new io.github.cevin.jqueue.memory.MemoryQueue(
                    config.getName(), config.getDefaultQueue(), config.getRetryAfter(), manager.getSerializer()
            ) {
                @Override
                protected Job doPop(String queue) {
                    if (popCalls.incrementAndGet() <= 2) {
                        throw new QueueException("Simulated temporary broker disconnect");
                    }
                    return super.doPop(queue);
                }
            });
            manager.addWorkerListener(new WorkerListener() {
                @Override
                public void beforeProcess(Job job) {
                    throw new RuntimeException("Buggy beforeProcess listener");
                }

                @Override
                public void afterProcess(Job job) {
                    throw new RuntimeException("Buggy afterProcess listener");
                }
            });
            manager.addConnectionConfig(QueueConnectionConfig.builder("flaky", "flaky-driver").build());
            manager.getConsumerRegistry().register("alive", (payload, ctx) -> recovered.countDown());
            manager.dispatcher().dispatch("alive", "still-working").onConnection("flaky").send();

            try (QueueWorker worker = manager.createWorker("flaky", "default", WorkerOptions.builder()
                    .sleep(Duration.ofMillis(20))
                    .build())) {
                worker.start();
                assertTrue(recovered.await(3, java.util.concurrent.TimeUnit.SECONDS),
                        "Worker loop must recover from transient pop failures and buggy listeners");
                assertTrue(worker.isRunning());
            }
        }
    }

    @Test
    void fullLifecycleInterceptorCapturesAllStagesAndCanCancelDispatch() {
        List<String> events = new ArrayList<>();
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            manager.addInterceptor(new QueueInterceptor() {
                @Override
                public boolean onDispatching(QueueEvent event) {
                    events.add("DISPATCHING:" + event.queueName() + ":" + event.handlerName() + ":" + event.rawData());
                    return !"blocked".equals(event.rawData());
                }

                @Override
                public void onDispatched(QueueEvent event) {
                    events.add("DISPATCHED:" + event.jobId() + ":" + event.queueName());
                }

                @Override
                public void onJobReceived(QueueEvent event) {
                    events.add("RECEIVED:" + event.queueName() + ":" + event.handlerName());
                }

                @Override
                public void onJobStarting(QueueEvent event) {
                    events.add("STARTING:" + event.handlerName() + ":" + event.rawData());
                }

                @Override
                public void onJobSucceeded(QueueEvent event) {
                    events.add("SUCCEEDED:" + event.handlerName() + ":elapsed>=" + !event.elapsed().isNegative());
                }

                @Override
                public void onWorkerStarting(String conn, String queue) {
                    events.add("WORKER_START:" + conn + ":" + queue);
                }

                @Override
                public void onWorkerStopping(String conn, String queue) {
                    events.add("WORKER_STOPPING:" + conn + ":" + queue);
                }

                @Override
                public void onWorkerStopped(String conn, String queue) {
                    events.add("WORKER_STOPPED:" + conn + ":" + queue);
                }
            });

            manager.getConsumerRegistry().register("audit", (payload, ctx) -> events.add("HANDLE:" + payload));

            // Blocked dispatch should return CANCELLED and never enqueue
            var blocked = manager.dispatcher().dispatch("audit", "blocked").onQueue("q1").send();
            assertFalse(blocked.isSuccess());
            assertEquals(io.github.cevin.jqueue.core.job.DispatchResult.Status.CANCELLED, blocked.status());
            assertFalse(blocked.hasException());
            assertEquals(0L, manager.connection("memory").size("q1"));

            // Normal dispatch triggers full sequence
            var res = manager.dispatcher().dispatch("audit", "ok").onQueue("q1").send();
            assertTrue(res.isSuccess());
            assertNotNull(res.jobId());

            QueueWorker worker = manager.createWorker("memory", "q1", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());

            worker.start();
            worker.stop();

            assertTrue(events.contains("DISPATCHING:q1:audit:ok"));
            assertTrue(events.contains("DISPATCHED:" + res.jobId() + ":q1"));
            assertTrue(events.contains("RECEIVED:q1:audit"));
            assertTrue(events.contains("STARTING:audit:ok"));
            assertTrue(events.contains("HANDLE:ok"));
            assertTrue(events.contains("SUCCEEDED:audit:elapsed>=true"));
            assertTrue(events.contains("WORKER_START:memory:q1"));
            assertTrue(events.contains("WORKER_STOPPING:memory:q1"));
            assertTrue(events.contains("WORKER_STOPPED:memory:q1"));
        }
    }

    public static class CustomHttpTransport implements HttpTransport {
        @Override
        public HttpResponseData execute(HttpRequestData request) {
            return new HttpResponseData(200, "custom-ok");
        }
    }

    @Test
    void registersCustomHttpTransportByClassName() throws Exception {
        try (QueueManager manager = new QueueManager()) {
            manager.registerHttpTransportClass(CustomHttpTransport.class.getName());
            HttpTransport.HttpResponseData resp = manager.getHttpTransport().execute(
                    new HttpTransport.HttpRequestData("GET", "http://example.invalid", java.util.Map.of(), null, Duration.ofSeconds(1))
            );
            assertEquals(200, resp.statusCode());
            assertEquals("custom-ok", resp.body());
        }
    }

    @Test
    void propagatesTraceIdThroughPayloadContextEventAndMdc() {
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            AtomicReference<String> ctxTrace = new AtomicReference<>();
            AtomicReference<String> mdcTrace = new AtomicReference<>();
            AtomicReference<String> eventTrace = new AtomicReference<>();

            manager.addInterceptor(new QueueInterceptor() {
                @Override
                public void onJobStarting(QueueEvent event) {
                    eventTrace.set(event.traceId());
                }
            });
            manager.getConsumerRegistry().register("traced", (payload, ctx) -> {
                ctxTrace.set(ctx.getTraceId());
                mdcTrace.set(org.slf4j.MDC.get("traceId"));
            });

            org.slf4j.MDC.put("traceId", "trace-abc-123");
            try {
                manager.dispatcher().dispatch("traced", "hello").send();
            } finally {
                org.slf4j.MDC.remove("traceId");
            }

            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());

            assertEquals("trace-abc-123", ctxTrace.get());
            assertEquals("trace-abc-123", mdcTrace.get());
            assertEquals("trace-abc-123", eventTrace.get());
            assertNull(org.slf4j.MDC.get("traceId"), "Worker must clean up MDC after job finishes");
        }
    }

    public static class GreetingService {
        String greet(String name) {
            return "Hi, " + name + "!";
        }
    }

    public static class SendGreetingJob implements JQueueJob {
        private static final List<String> RESULTS = new ArrayList<>();
        private String name;

        public SendGreetingJob() {
        }

        public SendGreetingJob(String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        @Override
        public void handle(JobContext context) {
            GreetingService svc = context.getBean(GreetingService.class);
            RESULTS.add(svc.greet(name));
        }

        @Override
        public void onSuccess(JobContext context) {
            RESULTS.add("done:" + name);
        }
    }

    @Test
    void dispatchesSelfContainedQueueJobWithoutManualConsumerRegistration() {
        SendGreetingJob.RESULTS.clear();
        try (QueueManager manager = new QueueManager()) {
            manager.setDefaultConnection("memory");
            GreetingService service = new GreetingService();
            manager.setBeanResolver(type -> type == GreetingService.class ? service : null);

            // Laravel-style: dispatch(new Job()) with zero consumer registration
            var res = manager.dispatcher().dispatch(new SendGreetingJob("Cevin"));
            assertTrue(res.isSuccess());
            assertNotNull(res.jobId());

            QueueWorker worker = manager.createWorker("memory", "default", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());

            assertEquals(List.of("Hi, Cevin!", "done:Cevin"), SendGreetingJob.RESULTS);
        }
    }
}
