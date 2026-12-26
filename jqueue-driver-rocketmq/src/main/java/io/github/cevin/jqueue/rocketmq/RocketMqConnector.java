package io.github.cevin.jqueue.rocketmq;

import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.QueueConnector;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;

/**
 * Connector for {@link RocketMqQueue}.
 */
public class RocketMqConnector implements QueueConnector {

    private final QueueManager queueManager;
    private final DefaultMQProducer defaultProducer;
    private final DefaultLitePullConsumer defaultConsumer;

    public RocketMqConnector(QueueManager queueManager) {
        this(queueManager, null, null);
    }

    public RocketMqConnector(QueueManager queueManager,
                             DefaultMQProducer defaultProducer,
                             DefaultLitePullConsumer defaultConsumer) {

        this.queueManager = queueManager;
        this.defaultProducer = defaultProducer;
        this.defaultConsumer = defaultConsumer;

    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        DefaultMQProducer optionProducer = config.getOption("producer", DefaultMQProducer.class);
        DefaultLitePullConsumer optionConsumer = config.getOption("consumer", DefaultLitePullConsumer.class);
        boolean ownsClient = false;
        DefaultMQProducer producer;
        DefaultLitePullConsumer consumer;

        if (optionProducer != null && optionConsumer != null) {
            producer = optionProducer;
            consumer = optionConsumer;
        } else if (defaultProducer != null && defaultConsumer != null) {
            producer = defaultProducer;
            consumer = defaultConsumer;
        } else {
            producer = createProducer(config);
            consumer = createConsumer(config);

            try {

                producer.start();
                consumer.start();
            } catch (MQClientException e) {
                throw new QueueException("Failed to start RocketMQ client", e);
            }
            ownsClient = true;
        }

        return createQueue(config, producer, consumer, ownsClient);

    }

    protected Queue createQueue(QueueConnectionConfig config,
                                DefaultMQProducer producer,
                                DefaultLitePullConsumer consumer,
                                boolean ownsClient) {

        return new RocketMqQueue(
                config.getName(),
                config.getDefaultQueue(),
                queueManager.getSerializer(),
                producer,
                consumer,
                ownsClient,
                config.getString("tag", "*"),
                config.getLong("pollTimeoutMillis", 200L),
                config.getInt("pullBatchSize", 10)
        );

    }

    protected DefaultMQProducer createProducer(QueueConnectionConfig config) {

        String namesrvAddr = config.getString("namesrvAddr", "127.0.0.1:9876");
        String group = config.getString("producerGroup", "jqueue-producer-group");
        DefaultMQProducer producer = new DefaultMQProducer(group);
        producer.setNamesrvAddr(namesrvAddr);
        return producer;

    }

    protected DefaultLitePullConsumer createConsumer(QueueConnectionConfig config) {

        String namesrvAddr = config.getString("namesrvAddr", "127.0.0.1:9876");
        String group = config.getString("consumerGroup", "jqueue-consumer-group");
        DefaultLitePullConsumer consumer = new DefaultLitePullConsumer(group);
        consumer.setNamesrvAddr(namesrvAddr);
        consumer.setPullBatchSize(config.getInt("pullBatchSize", 10));
        return consumer;

    }
}
