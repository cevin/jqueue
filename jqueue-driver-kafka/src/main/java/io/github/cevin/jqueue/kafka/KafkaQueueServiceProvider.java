package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;
import io.github.cevin.jqueue.core.delay.DelayedJobStore;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;

/**
 * Service provider for registering the {@code kafka} driver.
 */
public class KafkaQueueServiceProvider implements QueueServiceProvider {

    private final KafkaProducer<String, String> defaultProducer;
    private final Consumer<String, String> defaultConsumer;
    private final DelayedJobStore defaultDelayedJobStore;

    public KafkaQueueServiceProvider() {
        this(null, null, null);
    }

    public KafkaQueueServiceProvider(DelayedJobStore defaultDelayedJobStore) {
        this(null, null, defaultDelayedJobStore);
    }

    public KafkaQueueServiceProvider(KafkaProducer<String, String> defaultProducer,
                                     KafkaConsumer<String, String> defaultConsumer,
                                     DelayedJobStore defaultDelayedJobStore) {
        this(defaultProducer, (Consumer<String, String>) defaultConsumer, defaultDelayedJobStore);
    }

    public KafkaQueueServiceProvider(KafkaProducer<String, String> defaultProducer,
                                     Consumer<String, String> defaultConsumer,
                                     DelayedJobStore defaultDelayedJobStore) {

        this.defaultProducer = defaultProducer;
        this.defaultConsumer = defaultConsumer;
        this.defaultDelayedJobStore = defaultDelayedJobStore;

    }

    @Override
    public void register(QueueManager manager) {
        manager.addConnector("kafka", createConnector(manager));
    }

    protected KafkaConnector createConnector(QueueManager manager) {
        return new KafkaConnector(manager, defaultProducer, defaultConsumer, defaultDelayedJobStore);
    }
}
