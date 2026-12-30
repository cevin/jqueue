package io.github.cevin.jqueue.spring;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.consumer.JQueueJob;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.spring.autoconfigure.JQueueProperties;
import io.github.cevin.jqueue.spring.lifecycle.QueueWorkerLifecycle;
import io.github.cevin.jqueue.spring.listener.QueueConsumerRegistrar;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.util.Map;
import org.springframework.context.support.GenericApplicationContext;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ListenerRoutesTest {

    static class Listener {

        final List<String> calls = new ArrayList<>();

        @QueueListener(queue = "orders", name = "audit", maxTries = 4, jobs = {"a", "b", "c"})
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
    void bindsNamedLocksAndInheritsOnlyMissingFields() {

        var source = new MapConfigurationPropertySource(Map.of(
                "jqueue.lock.store", "local",
                "jqueue.lock.stores.local.driver", "memory",
                "jqueue.connections.mem.driver", "memory",
                "jqueue.connections.mem.lock.ttl-seconds", "45",
                "jqueue.connections.mem.queues.orders.lock.name", "order"));
        var props = new Binder(source).bind("jqueue", JQueueProperties.class).get();

        try (QueueManager manager = new QueueManager()) {

            props.configureLocks(manager.locks());
            var options = manager.locks().options("mem", "orders", null);
            assertEquals("local", options.store());
            assertEquals("order", options.name());
            assertEquals(45L, options.ttlSeconds());
            assertNotNull(manager.locks().provider("mem", options.store()));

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
            assertEquals(1, worker.getOptions().getMaxTries());
            assertEquals(4, manager.getConsumerRegistry().find("a").orElseThrow().maxTries());

            for (int i = 0; i < 6; i++) {
                assertTrue(worker.runNextJob());
            }

            assertEquals(List.of("a", "b", "c", "self"), context.getBean(Listener.class).calls);
            assertEquals(2, worker.getFailedJobs());

        }

    }
}
