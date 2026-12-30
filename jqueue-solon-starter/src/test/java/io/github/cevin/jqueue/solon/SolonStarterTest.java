package io.github.cevin.jqueue.solon;

import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.QueueDispatcher;
import org.junit.jupiter.api.Test;
import org.noear.solon.Solon;
import org.noear.solon.annotation.Component;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SolonStarterTest {

    static final CountDownLatch beanLatch = new CountDownLatch(1);
    static final CountDownLatch annLatch = new CountDownLatch(1);
    static final AtomicReference<String> beanVal = new AtomicReference<>();
    static final AtomicReference<String> annVal = new AtomicReference<>();

    @Component
    public static class SampleConsumer implements QueueConsumer<String> {
        @Override
        public String handlerName() {
            return "solon-bean";
        }

        @Override
        public String queue() {
            return "solon-q1";
        }

        @Override
        public void handle(String payload, JobContext context) {
            beanVal.set(payload);
            beanLatch.countDown();
        }
    }

    @Component
    public static class SampleListener {
        @QueueListener(queue = "solon-q2", name = "listener", jobs = {"solon-ann", "other"}, sleepMillis = 0,
                threadType = io.github.cevin.jqueue.core.worker.WorkerThreadType.PLATFORM)
        public void onMessage(String payload) {
            annVal.set(payload);
            annLatch.countDown();
        }
    }

    @Test
    void solonPluginDiscoversConsumerBeanAndQueueListenerAndStopsGracefully() throws Exception {
        Solon.start(SolonStarterTest.class, new String[]{
                "--jqueue.default-connection=memory",
                "--jqueue.worker.sleep-millis=200",
                "--jqueue.connections.memory.driver=memory",
                "--jqueue.connections.memory.worker.sleep-millis=25",
                "--jqueue.connections.memory.queues.solon-q1.concurrency=2",
                "--jqueue.connections.memory.queues.solon-q1.sleep-millis=15",
                "--jqueue.connections.memory.queues.solon-q1.virtual-threads=true",
                "--jqueue.connections.memory.queues.solon-jobs-only.concurrency=3",
                "--jqueue.connections.memory.queues.solon-jobs-only.sleep-millis=30",
                "--jqueue.connections.memory.queues.solon-disabled.auto-start=false",
                "--jqueue.connections.memory.worker.virtual-threads=true"
        });
        try {
            QueueDispatcher dispatcher = Solon.context().getBean(QueueDispatcher.class);
            dispatcher.dispatch("solon-bean", "hello-bean").onQueue("solon-q1").send();
            dispatcher.dispatch("solon-ann", "hello-ann").onQueue("solon-q2").send();

            assertTrue(beanLatch.await(3, TimeUnit.SECONDS));
            assertTrue(annLatch.await(3, TimeUnit.SECONDS));
            assertEquals("hello-bean", beanVal.get());
            assertEquals("hello-ann", annVal.get());

            io.github.cevin.jqueue.core.QueueManager manager =
                    Solon.context().getBean(io.github.cevin.jqueue.core.QueueManager.class);
            var q1Worker = manager.getManagedWorkers().stream()
                    .filter(w -> "solon-q1".equals(w.getQueueName())).findFirst().orElseThrow();
            assertEquals(2, q1Worker.getOptions().getConcurrency());
            assertEquals(java.time.Duration.ofMillis(15), q1Worker.getOptions().getSleep());
            assertTrue(q1Worker.getOptions().isVirtualThreads());

            var q2Worker = manager.getManagedWorkers().stream()
                    .filter(w -> "solon-q2".equals(w.getQueueName())).findFirst().orElseThrow();
            assertEquals(1, q2Worker.getOptions().getConcurrency());
            assertEquals(java.time.Duration.ZERO, q2Worker.getOptions().getSleep());
            assertEquals(false, q2Worker.getOptions().isVirtualThreads());

            var jobsOnlyWorker = manager.getManagedWorkers().stream()
                    .filter(w -> "solon-jobs-only".equals(w.getQueueName())).findFirst().orElseThrow();
            assertEquals(3, jobsOnlyWorker.getOptions().getConcurrency());
            assertEquals(java.time.Duration.ofMillis(30), jobsOnlyWorker.getOptions().getSleep());
            assertTrue(jobsOnlyWorker.getOptions().isVirtualThreads());
            assertTrue(manager.getManagedWorkers().stream().noneMatch(w -> "solon-disabled".equals(w.getQueueName())));
        } finally {
            Solon.stopBlock();
        }
    }
}
