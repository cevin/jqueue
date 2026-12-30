package io.github.cevin.jqueue.spring;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.consumer.JQueueJob;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.spring.autoconfigure.JQueueProperties;
import io.github.cevin.jqueue.spring.lifecycle.QueueWorkerLifecycle;
import io.github.cevin.jqueue.spring.listener.QueueConsumerRegistrar;
import org.junit.jupiter.api.Test;
import org.springframework.context.support.GenericApplicationContext;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ListenerRoutesTest {

    static class Listener {

        final List<String> calls = new ArrayList<>();

        @QueueListener(queue = "orders", name = "audit", jobs = {"a", "b", "c"})
        public void receive(String value) {
            calls.add(value);
        }
    }

    public record Self(String value) implements JQueueJob {

        @Override
        public void handle(JobContext context) {
            context.getBean(Listener.class).calls.add("self");
        }
    }

    @Test
    void routesOnlyDeclaredNamesAndLeavesSelfContainedJobsAlone() {

        try (var context = new GenericApplicationContext(); var manager = new QueueManager()) {

            context.registerBean(Listener.class);
            context.refresh();
            manager.setDefaultConnection("memory").setBeanResolver(context::getBean);
            var props = new JQueueProperties();
            props.setDefaultConnection("memory");
            var lifecycle = new QueueWorkerLifecycle(manager, props);
            new QueueConsumerRegistrar(context, manager, lifecycle, props).afterSingletonsInstantiated();

            for (String name : List.of("a", "b", "c", "d", "audit")) {
                manager.dispatcher().dispatch(name, name).onQueue("orders").sendOrException();
            }

            manager.dispatcher().dispatchJob(new Self("job")).onQueue("orders").sendOrException();
            assertEquals(1, lifecycle.getWorkers().size());
            var worker = lifecycle.getWorkers().get(0);

            for (int i = 0; i < 6; i++) {
                assertTrue(worker.runNextJob());
            }

            assertEquals(List.of("a", "b", "c", "self"), context.getBean(Listener.class).calls);
            assertEquals(2, worker.getFailedJobs());

        }

    }
}
