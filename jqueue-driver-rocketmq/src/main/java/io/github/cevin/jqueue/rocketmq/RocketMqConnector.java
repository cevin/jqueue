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

        if ((optionProducer == null) != (optionConsumer == null)) {
            throw new QueueException("RocketMQ requires a producer and consumer pair");
        }

        if (optionProducer != null) {
            producer = optionProducer;
            consumer = optionConsumer;
        } else if (defaultProducer != null && defaultConsumer != null && !config.hasOption("namesrvAddr")) {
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

        String namespace = config.getString("namespace", null);

        if (namespace != null && !namespace.isBlank()) {
            producer.setNamespace(namespace);
        }

        String instanceName = config.getString("instanceName", null);

        if (instanceName != null && !instanceName.isBlank()) {
            producer.setInstanceName(instanceName);
        }

        String unitName = config.getString("unitName", null);

        if (unitName != null && !unitName.isBlank()) {
            producer.setUnitName(unitName);
        }

        int sendMsgTimeoutMillis = config.getInt("sendMsgTimeoutMillis", 0);

        if (sendMsgTimeoutMillis > 0) {
            producer.setSendMsgTimeout(sendMsgTimeoutMillis);
        }

        int retryTimes = config.getInt("retryTimesWhenSendFailed", -1);

        if (retryTimes >= 0) {
            producer.setRetryTimesWhenSendFailed(retryTimes);
        }

        int retryAsyncTimes = config.getInt("retryTimesWhenSendAsyncFailed", -1);

        if (retryAsyncTimes >= 0) {
            producer.setRetryTimesWhenSendAsyncFailed(retryAsyncTimes);
        }

        int maxMessageSize = config.getInt("maxMessageSize", 0);

        if (maxMessageSize > 0) {
            producer.setMaxMessageSize(maxMessageSize);
        }

        if (config.getOption("vipChannelEnabled") != null) {
            producer.setVipChannelEnabled(config.getBoolean("vipChannelEnabled", false));
        }

        return producer;

    }

    protected DefaultLitePullConsumer createConsumer(QueueConnectionConfig config) {

        String namesrvAddr = config.getString("namesrvAddr", "127.0.0.1:9876");
        String group = config.getString("consumerGroup", "jqueue-consumer-group");
        DefaultLitePullConsumer consumer = new DefaultLitePullConsumer(group);
        consumer.setNamesrvAddr(namesrvAddr);
        consumer.setPullBatchSize(config.getInt("pullBatchSize", 10));

        String namespace = config.getString("namespace", null);

        if (namespace != null && !namespace.isBlank()) {
            consumer.setNamespace(namespace);
        }

        String instanceName = config.getString("instanceName", null);

        if (instanceName != null && !instanceName.isBlank()) {
            consumer.setInstanceName(instanceName);
        }

        String unitName = config.getString("unitName", null);

        if (unitName != null && !unitName.isBlank()) {
            consumer.setUnitName(unitName);
        }

        int pullThreadNums = config.getInt("consumerPullThreadNums", 0);

        if (pullThreadNums > 0) {
            consumer.setPullThreadNums(pullThreadNums);
        }

        if (config.getOption("vipChannelEnabled") != null) {
            consumer.setVipChannelEnabled(config.getBoolean("vipChannelEnabled", false));
        }

        return consumer;

    }
}
