package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.delay.DelayedJobStore;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.QueueConnector;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.lang.reflect.Constructor;
import java.util.Properties;

/**
 * Connector for {@link KafkaQueue}.
 * Accepts pre-created {@link KafkaProducer} / {@link KafkaConsumer} via options or constructor,
 * and requires an explicit {@link DelayedJobStore} for delayed jobs.
 */
public class KafkaConnector implements QueueConnector {

    private final QueueManager queueManager;
    private final KafkaProducer<String, String> defaultProducer;
    private final KafkaConsumer<String, String> defaultConsumer;
    private final DelayedJobStore defaultDelayedJobStore;

    public KafkaConnector(QueueManager queueManager) {
        this(queueManager, null, null, null);
    }

    public KafkaConnector(QueueManager queueManager,
                          KafkaProducer<String, String> defaultProducer,
                          KafkaConsumer<String, String> defaultConsumer,
                          DelayedJobStore defaultDelayedJobStore) {

        this.queueManager = queueManager;
        this.defaultProducer = defaultProducer;
        this.defaultConsumer = defaultConsumer;
        this.defaultDelayedJobStore = defaultDelayedJobStore;

    }

    @Override
    @SuppressWarnings("unchecked")
    public Queue connect(QueueConnectionConfig config) {

        KafkaProducer<String, String> optionProducer = config.getOption("producer", KafkaProducer.class);
        KafkaConsumer<String, String> optionConsumer = config.getOption("consumer", KafkaConsumer.class);
        boolean ownsClient = false;
        KafkaProducer<String, String> producer;
        KafkaConsumer<String, String> consumer;

        if (optionProducer != null && optionConsumer != null) {
            producer = optionProducer;
            consumer = optionConsumer;
        } else if (defaultProducer != null && defaultConsumer != null) {
            producer = defaultProducer;
            consumer = defaultConsumer;
        } else {
            producer = createProducer(config);
            consumer = createConsumer(config);
            ownsClient = true;
        }

        DelayedJobStore delayedStore = resolveDelayedJobStore(config);
        long pollTimeoutMillis = config.getLong("pollTimeoutMillis", 200L);
        long delayPollIntervalMillis = config.getLong("delayPollIntervalMillis", 1000L);
        int delayPollBatchSize = config.getInt("delayPollBatchSize", 100);

        return new KafkaQueue(
                queueManager,
                config.getName(),
                config.getDefaultQueue(),
                queueManager.getSerializer(),
                producer,
                consumer,
                ownsClient,
                pollTimeoutMillis,
                delayedStore,
                delayPollIntervalMillis,
                delayPollBatchSize
        );

    }

    protected DelayedJobStore resolveDelayedJobStore(QueueConnectionConfig config) {

        DelayedJobStore optionStore = config.getOption("delayedStore", DelayedJobStore.class);

        if (optionStore != null) {
            return optionStore;
        }

        String storeClass = config.getString("delayedStoreClass", null);

        if (storeClass != null && !storeClass.isBlank()) {
            return instantiateDelayedStore(storeClass);
        }

        if (defaultDelayedJobStore != null) {
            return defaultDelayedJobStore;
        }

        return queueManager.getDelayedJobStore();

    }

    protected DelayedJobStore instantiateDelayedStore(String className) {

        try {

            Class<?> clazz = Class.forName(className);

            if (!DelayedJobStore.class.isAssignableFrom(clazz)) {
                throw new QueueException("Class " + className + " must implement DelayedJobStore");
            }

            Constructor<?> ctor = clazz.getDeclaredConstructor();
            ctor.setAccessible(true);
            return (DelayedJobStore) ctor.newInstance();

        } catch (QueueException e) {
            throw e;
        } catch (Exception e) {
            throw new QueueException("Failed to instantiate DelayedJobStore: " + className, e);
        }

    }

    protected KafkaProducer<String, String> createProducer(QueueConnectionConfig config) {

        Properties props = baseClientProps(config);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, config.getString("acks", "all"));

        String compressionType = config.getString("compressionType", null);

        if (compressionType != null && !compressionType.isBlank()) {
            props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compressionType);
        }

        return new KafkaProducer<>(props);

    }

    protected KafkaConsumer<String, String> createConsumer(QueueConnectionConfig config) {

        Properties props = baseClientProps(config);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.getString("groupId", "jqueue-consumer-group"));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, config.getString("autoOffsetReset", "earliest"));
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(config.getInt("maxPollRecords", 10)));
        return new KafkaConsumer<>(props);

    }

    protected Properties baseClientProps(QueueConnectionConfig config) {

        Properties props = new Properties();
        props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, config.getString("bootstrapServers", "localhost:9092"));

        String securityProtocol = config.getString("securityProtocol", null);

        if (securityProtocol != null && !securityProtocol.isBlank()) {
            props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, securityProtocol);
        }

        String saslMechanism = config.getString("saslMechanism", null);

        if (saslMechanism != null && !saslMechanism.isBlank()) {
            props.put(SaslConfigs.SASL_MECHANISM, saslMechanism);
        }

        String saslJaasConfig = config.getString("saslJaasConfig", null);

        if (saslJaasConfig != null && !saslJaasConfig.isBlank()) {
            props.put(SaslConfigs.SASL_JAAS_CONFIG, saslJaasConfig);
        }

        return props;

    }
}
