package io.github.cevin.jqueue.core.worker;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.job.JobContext;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerThreadTypeTest {

    private static boolean isCurrentThreadVirtual() {

        try {
            Method m = Thread.class.getMethod("isVirtual");
            return Boolean.TRUE.equals(m.invoke(Thread.currentThread()));
        } catch (ReflectiveOperationException e) {
            return false;
        }

    }

    @Test
    void workerUsesVirtualThreadsWhenEnabledAndSupportedOrPlatformWhenDisabled() throws Exception {
        boolean supported = WorkerExecutorFactory.isVirtualThreadsSupported();

        try (QueueManager manager = new QueueManager()) {
            manager.boot();

            CountDownLatch virtualLatch = new CountDownLatch(1);
            AtomicBoolean ranOnVirtual = new AtomicBoolean(false);
            manager.getConsumerRegistry().register("v-job", (String payload, JobContext ctx) -> {
                ranOnVirtual.set(isCurrentThreadVirtual());
                virtualLatch.countDown();
            });

            CountDownLatch platformLatch = new CountDownLatch(1);
            AtomicBoolean ranOnPlatformVirtual = new AtomicBoolean(true);
            manager.getConsumerRegistry().register("p-job", (String payload, JobContext ctx) -> {
                ranOnPlatformVirtual.set(isCurrentThreadVirtual());
                platformLatch.countDown();
            });

            QueueWorker virtualWorker = manager.createWorker("memory", "q-virtual", WorkerOptions.builder()
                    .concurrency(1)
                    .sleep(Duration.ofMillis(10))
                    .virtualThreads(true)
                    .build());
            QueueWorker platformWorker = manager.createWorker("memory", "q-platform", WorkerOptions.builder()
                    .concurrency(1)
                    .sleep(Duration.ofMillis(10))
                    .virtualThreads(false)
                    .build());

            virtualWorker.start();
            platformWorker.start();

            try {
                manager.dispatcher().dispatch("v-job", "hi").onConnection("memory").onQueue("q-virtual").send();
                manager.dispatcher().dispatch("p-job", "hi").onConnection("memory").onQueue("q-platform").send();

                assertTrue(virtualLatch.await(3, TimeUnit.SECONDS));
                assertTrue(platformLatch.await(3, TimeUnit.SECONDS));
                assertEquals(supported, ranOnVirtual.get());
                assertFalse(ranOnPlatformVirtual.get());
            } finally {
                virtualWorker.stop();
                platformWorker.stop();
            }
        }
    }
}
