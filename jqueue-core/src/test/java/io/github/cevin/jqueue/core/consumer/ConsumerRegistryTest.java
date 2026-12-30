package io.github.cevin.jqueue.core.consumer;

import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JacksonJobSerializer;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConsumerRegistryTest {

    private final ConsumerRegistry registry = new ConsumerRegistry(new JacksonJobSerializer());

    @Test
    void unregisterRemovesDefaultEvenWhenRegisteredUnderAnAlias() {

        QueueConsumer<String> consumer = (data, ctx) -> {};
        registry.register("alias", consumer);
        JobPayload payload = payload("alias", "default");
        assertSame(consumer, registry.resolve(payload).orElseThrow());

        assertTrue(registry.unregister("alias"));
        assertTrue(registry.resolve(payload).isEmpty());
        assertFalse(registry.unregister("alias"));

        QueueConsumer<String> replacement = (data, ctx) -> {};
        registry.register("new", replacement);
        assertSame(replacement, registry.resolve(payload).orElseThrow());

    }

    @Test
    void unregisterRemovesExplicitQueuesAndPreservesOtherBindings() {

        QueueConsumer<String> first = (data, ctx) -> {};
        QueueConsumer<String> second = (data, ctx) -> {};
        registry.registerForQueue("a", first);
        registry.registerForQueue("b", first);
        registry.registerForQueue("c", first);
        registry.registerForQueue("c", second);
        registry.register("alias", first);

        assertTrue(registry.unregister(first.handlerName()));
        assertTrue(registry.resolve(payload("unknown", "a")).isEmpty());
        assertTrue(registry.resolve(payload("unknown", "b")).isEmpty());
        assertSame(second, registry.resolve(payload("unknown", "c")).orElseThrow());
        assertSame(first, registry.resolve(payload("alias", "a")).orElseThrow());
        assertSame(first, registry.resolve(payload("unknown", "default")).orElseThrow());

    }

    @Test
    void replacementDoesNotInheritOldQueueBindings() {

        QueueConsumer<String> first = (data, ctx) -> {};
        QueueConsumer<String> second = (data, ctx) -> {};
        registry.registerForQueue("old", first);
        registry.register(first.handlerName(), second);

        assertTrue(registry.resolve(payload("unknown", "old")).isEmpty());
        assertSame(second, registry.resolve(payload("unknown", "default")).orElseThrow());

    }

    private JobPayload payload(String handler, String queue) {
        return JobPayload.builder().handler(handler).queue(queue).build();
    }
}
