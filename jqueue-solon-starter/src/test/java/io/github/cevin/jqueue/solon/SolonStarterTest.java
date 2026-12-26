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
        @QueueListener(queue = "solon-q2", handler = "solon-ann")
        public void onMessage(String payload) {
            annVal.set(payload);
            annLatch.countDown();
        }
    }

    @Test
    void solonPluginDiscoversConsumerBeanAndQueueListenerAndStopsGracefully() throws Exception {
        Solon.start(SolonStarterTest.class, new String[]{
                "--jqueue.default-connection=memory",
                "--jqueue.worker.sleep-millis=20",
                "--jqueue.connections.memory.driver=memory"
        });
        try {
            QueueDispatcher dispatcher = Solon.context().getBean(QueueDispatcher.class);
            dispatcher.dispatch("solon-bean", "hello-bean").onQueue("solon-q1").send();
            dispatcher.dispatch("solon-ann", "hello-ann").onQueue("solon-q2").send();

            assertTrue(beanLatch.await(3, TimeUnit.SECONDS));
            assertTrue(annLatch.await(3, TimeUnit.SECONDS));
            assertEquals("hello-bean", beanVal.get());
            assertEquals("hello-ann", annVal.get());
        } finally {
            Solon.stopBlock();
        }
    }
}
