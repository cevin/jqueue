package io.github.cevin.jqueue.rocketmq;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;
import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.client.producer.DefaultMQProducer;

/**
 * Laravel-style service provider for registering the {@code rocketmq} driver.
 */
public class RocketMqQueueServiceProvider implements QueueServiceProvider {

    private final DefaultMQProducer defaultProducer;
    private final DefaultLitePullConsumer defaultConsumer;

    public RocketMqQueueServiceProvider() {

        this(null, null);
    }

    public RocketMqQueueServiceProvider(DefaultMQProducer defaultProducer,
                                        DefaultLitePullConsumer defaultConsumer) {

        this.defaultProducer = defaultProducer;
        this.defaultConsumer = defaultConsumer;
    }

    @Override
    public void register(QueueManager manager) {

        manager.addConnector("rocketmq", createConnector(manager));
    }

    protected RocketMqConnector createConnector(QueueManager manager) {

        return new RocketMqConnector(manager, defaultProducer, defaultConsumer);
    }
}
