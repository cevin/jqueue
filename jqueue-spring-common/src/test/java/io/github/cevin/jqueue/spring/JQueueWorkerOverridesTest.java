package io.github.cevin.jqueue.spring;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.worker.QueueWorker;
import io.github.cevin.jqueue.core.worker.WorkerOptions;
import io.github.cevin.jqueue.core.worker.WorkerThreadType;
import io.github.cevin.jqueue.spring.autoconfigure.JQueueProperties;
import io.github.cevin.jqueue.spring.lifecycle.QueueWorkerLifecycle;
import io.github.cevin.jqueue.spring.listener.QueueConsumerRegistrar;
import org.junit.jupiter.api.Test;
import org.springframework.context.support.GenericApplicationContext;

import java.time.Duration;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JQueueWorkerOverridesTest {

    static class ListenerBean {

        @QueueListener(connection = "redis-notify", queue = "notification", concurrency = 10, sleepMillis = 0,
                threadType = WorkerThreadType.VIRTUAL)
        public void onNotification(String payload) {
        }

        @QueueListener(connection = "redis-notify", queue = "email", threadType = WorkerThreadType.PLATFORM)
        public void onEmail(String payload) {
        }

        @QueueListener(connection = "db-sync", queue = "delivery")
        public void onDelivery(String payload) {
        }
    }

    static class CustomConsumer implements QueueConsumer<String> {

        @Override
        public String handlerName() {
            return "custom-consumer";
        }

        @Override
        public String connection() {
            return "redis-notify";
        }

        @Override
        public String queue() {
            return "vip";
        }

        @Override
        public int concurrency() {
            return 4;
        }

        @Override
        public long sleepMillis() {
            return 25L;
        }

        @Override
        public WorkerThreadType threadType() {
            return WorkerThreadType.VIRTUAL;
        }

        @Override
        public void handle(String payload, JobContext context) {
        }
    }

    @Test
    void resolvesWorkerOptionsWithQueueConnectionGlobalAndExplicitPrecedence() {
        JQueueProperties props = new JQueueProperties();
        props.setDefaultConnection("redis-notify");
        props.getWorker().setConcurrency(1);
        props.getWorker().setSleepMillis(500L);
        props.getWorker().setMaxTries(3);
        props.getWorker().setBackoffSeconds(2L);
        props.getWorker().setShutdownTimeoutSeconds(10L);

        JQueueProperties.ConnectionProperties redisConn = new JQueueProperties.ConnectionProperties();
        redisConn.setDriver("memory");
        redisConn.getWorker().setConcurrency(2);
        redisConn.getWorker().setSleepMillis(50L);
        redisConn.getWorker().setMaxTries(5);
        redisConn.getWorker().setExponentialBackoff(true);

        JQueueProperties.WorkerOverrides emailQueue = new JQueueProperties.WorkerOverrides();
        emailQueue.setConcurrency(3);
        emailQueue.setSleepMillis(120L);
        emailQueue.setBackoffSeconds(7L);
        redisConn.getQueues().put("email", emailQueue);

        JQueueProperties.ConnectionProperties dbConn = new JQueueProperties.ConnectionProperties();
        dbConn.setDriver("memory");
        dbConn.getWorker().setSleepMillis(1000L);
        dbConn.getWorker().setVirtualThreads(true);

        props.getConnections().put("redis-notify", redisConn);
        props.getConnections().put("db-sync", dbConn);

        // Explicit annotation/consumer values beat queue, connection, and global defaults (including sleepMillis = 0)
        WorkerOptions notifOpts = props.resolveWorkerOptions("redis-notify", "notification", 10, 0L, null, null, Boolean.TRUE);
        assertEquals(10, notifOpts.getConcurrency());
        assertEquals(Duration.ZERO, notifOpts.getSleep());
        assertEquals(5, notifOpts.getMaxTries());
        assertTrue(notifOpts.isExponentialBackoff());
        assertTrue(notifOpts.isVirtualThreads());

        // Queue overrides beat connection and global defaults
        WorkerOptions emailOpts = props.resolveWorkerOptions("redis-notify", "email", null, null, null, null);
        assertEquals(3, emailOpts.getConcurrency());
        assertEquals(Duration.ofMillis(120), emailOpts.getSleep());
        assertEquals(5, emailOpts.getMaxTries());
        assertEquals(Duration.ofSeconds(7), emailOpts.getBackoff());
        assertTrue(emailOpts.isExponentialBackoff());
        assertEquals(false, emailOpts.isVirtualThreads());

        // Connection overrides beat global defaults
        WorkerOptions dbOpts = props.resolveWorkerOptions("db-sync", "delivery", null, null, null, null);
        assertEquals(1, dbOpts.getConcurrency());
        assertEquals(Duration.ofMillis(1000), dbOpts.getSleep());
        assertEquals(3, dbOpts.getMaxTries());
        assertTrue(dbOpts.isVirtualThreads());

        // Explicit false overrides connection-level true
        WorkerOptions forcedPlatformOpts = props.resolveWorkerOptions("db-sync", "delivery", null, null, null, null, Boolean.FALSE);
        assertEquals(false, forcedPlatformOpts.isVirtualThreads());

        // Null connection resolves via defaultConnection
        WorkerOptions defaultConnOpts = props.resolveWorkerOptions(null, "other", null, null, null, null);
        assertEquals(2, defaultConnOpts.getConcurrency());
        assertEquals(Duration.ofMillis(50), defaultConnOpts.getSleep());
    }

    @Test
    void registrarAppliesOverridesToListenersAndConsumerBeans() {
        JQueueProperties props = new JQueueProperties();
        props.setDefaultConnection("redis-notify");
        props.setAutoStartWorkers(false);
        props.getWorker().setConcurrency(1);
        props.getWorker().setSleepMillis(300L);

        JQueueProperties.ConnectionProperties redisConn = new JQueueProperties.ConnectionProperties();
        redisConn.setDriver("memory");
        redisConn.getWorker().setSleepMillis(50L);
        JQueueProperties.WorkerOverrides emailQueue = new JQueueProperties.WorkerOverrides();
        emailQueue.setConcurrency(6);
        emailQueue.setSleepMillis(80L);
        emailQueue.setVirtualThreads(true);
        redisConn.getQueues().put("email", emailQueue);

        JQueueProperties.WorkerOverrides jobsOnlyQueue = new JQueueProperties.WorkerOverrides();
        jobsOnlyQueue.setConcurrency(5);
        jobsOnlyQueue.setSleepMillis(40L);
        jobsOnlyQueue.setVirtualThreads(true);
        redisConn.getQueues().put("jobs-only", jobsOnlyQueue);

        JQueueProperties.WorkerOverrides disabledQueue = new JQueueProperties.WorkerOverrides();
        disabledQueue.setConcurrency(2);
        disabledQueue.setAutoStart(false);
        redisConn.getQueues().put("disabled-q", disabledQueue);

        JQueueProperties.ConnectionProperties dbConn = new JQueueProperties.ConnectionProperties();
        dbConn.setDriver("memory");
        dbConn.getWorker().setSleepMillis(1200L);

        props.getConnections().put("redis-notify", redisConn);
        props.getConnections().put("db-sync", dbConn);

        try (GenericApplicationContext ctx = new GenericApplicationContext();
             QueueManager manager = new QueueManager()) {
            manager.boot();
            manager.addConnectionConfig(redisConn.toConfig("redis-notify"));
            manager.addConnectionConfig(dbConn.toConfig("db-sync"));

            ctx.registerBean(ListenerBean.class);
            ctx.registerBean(CustomConsumer.class);
            ctx.refresh();

            QueueWorkerLifecycle lifecycle = new QueueWorkerLifecycle(manager, props);
            QueueConsumerRegistrar registrar = new QueueConsumerRegistrar(ctx, manager, lifecycle, props);
            registrar.afterSingletonsInstantiated();

            Map<String, QueueWorker> workers = lifecycle.getWorkers().stream()
                    .collect(Collectors.toMap(w -> w.getConnectionName() + "::" + w.getQueueName(), w -> w));

            QueueWorker notifWorker = workers.get("redis-notify::notification");
            assertNotNull(notifWorker);
            assertEquals(10, notifWorker.getOptions().getConcurrency());
            assertEquals(Duration.ZERO, notifWorker.getOptions().getSleep());
            assertTrue(notifWorker.getOptions().isVirtualThreads());

            QueueWorker emailWorker = workers.get("redis-notify::email");
            assertNotNull(emailWorker);
            assertEquals(6, emailWorker.getOptions().getConcurrency());
            assertEquals(Duration.ofMillis(80), emailWorker.getOptions().getSleep());
            assertEquals(false, emailWorker.getOptions().isVirtualThreads());

            QueueWorker vipWorker = workers.get("redis-notify::vip");
            assertNotNull(vipWorker);
            assertEquals(4, vipWorker.getOptions().getConcurrency());
            assertEquals(Duration.ofMillis(25), vipWorker.getOptions().getSleep());
            assertTrue(vipWorker.getOptions().isVirtualThreads());

            QueueWorker deliveryWorker = workers.get("db-sync::delivery");
            assertNotNull(deliveryWorker);
            assertEquals(1, deliveryWorker.getOptions().getConcurrency());
            assertEquals(Duration.ofMillis(1200), deliveryWorker.getOptions().getSleep());
            assertEquals(false, deliveryWorker.getOptions().isVirtualThreads());

            // Declared under queues.* without any listener/consumer -> auto-registered for pure JQueueJob usage
            QueueWorker jobsOnlyWorker = workers.get("redis-notify::jobs-only");
            assertNotNull(jobsOnlyWorker);
            assertEquals(5, jobsOnlyWorker.getOptions().getConcurrency());
            assertEquals(Duration.ofMillis(40), jobsOnlyWorker.getOptions().getSleep());
            assertTrue(jobsOnlyWorker.getOptions().isVirtualThreads());

            // queues.<q>.auto-start=false prevents auto-registration
            assertEquals(null, workers.get("redis-notify::disabled-q"));
        }
    }
}
