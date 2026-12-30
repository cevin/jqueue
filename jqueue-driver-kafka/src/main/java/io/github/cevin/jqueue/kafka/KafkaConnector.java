package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.delay.DelayedJobStore;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.QueueConnector;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.util.Properties;

/**
 * Connector for {@link KafkaQueue}.
 * Accepts pre-created {@link KafkaProducer} / {@link KafkaConsumer} via options or constructor,
 * and requires an explicit {@link DelayedJobStore} for delayed jobs.
 */
public class KafkaConnector implements QueueConnector {

    private final QueueManager queueManager;
    private final KafkaProducer<String, String> defaultProducer;
    private final Consumer<String, String> defaultConsumer;
    private final DelayedJobStore defaultDelayedJobStore;

    public KafkaConnector(QueueManager queueManager) {
        this(queueManager, null, null, null);
    }

    public KafkaConnector(QueueManager queueManager,
                          KafkaProducer<String, String> defaultProducer,
                          KafkaConsumer<String, String> defaultConsumer,
                          DelayedJobStore defaultDelayedJobStore) {
        this(queueManager, defaultProducer, (Consumer<String, String>) defaultConsumer, defaultDelayedJobStore);
    }

    public KafkaConnector(QueueManager queueManager,
                          KafkaProducer<String, String> defaultProducer,
                          Consumer<String, String> defaultConsumer,
                          DelayedJobStore defaultDelayedJobStore) {

        this.queueManager = queueManager;
        this.defaultProducer = defaultProducer;
        this.defaultConsumer = defaultConsumer;
        this.defaultDelayedJobStore = defaultDelayedJobStore;

    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        KafkaPartitionMode mode = partitionMode(config);
        int maxInFlight = maxInFlight(config);
        KafkaProducer<String, String> optionProducer = resolveOptionClient(config, "producer", KafkaProducer.class);
        Consumer<String, String> optionConsumer = resolveOptionClient(config, "consumer", Consumer.class);
        validateClientPair(config.getName(), optionProducer, optionConsumer, "option");

        if (!config.hasOption("producer", "bootstrapServers")) {
            validateClientPair(config.getName(), defaultProducer, defaultConsumer, "default");
        }

        boolean ownsClient = false;
        KafkaProducer<String, String> producer;
        Consumer<String, String> consumer;

        if (optionProducer != null) {
            producer = optionProducer;
            consumer = optionConsumer;
        } else if (defaultProducer != null && !config.hasOption("bootstrapServers")) {
            producer = defaultProducer;
            consumer = defaultConsumer;
        } else {
            producer = createProducer(config);
            consumer = createConsumer(config);
            ownsClient = true;
        }

        ResolvedDelayedStore resolvedStore = resolveDelayedStoreWithOwnership(config);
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
                resolvedStore.store(),
                resolvedStore.owned(),
                delayPollIntervalMillis,
                delayPollBatchSize,
                mode,
                maxInFlight
        );

    }

    private KafkaPartitionMode partitionMode(QueueConnectionConfig config) {

        String code = config.getString("partitionMode", KafkaPartitionMode.SERIAL.getCode());
        KafkaPartitionMode mode = KafkaPartitionMode.fromCode(code);

        if (mode == null) {
            throw new QueueException("Unknown Kafka partitionMode '" + code + "' on " + config.getName());
        }

        return mode;

    }

    private int maxInFlight(QueueConnectionConfig config) {

        int limit = config.getInt("maxInFlightPerPartition", 32);

        if (limit < 1) {
            throw new QueueException("Kafka maxInFlightPerPartition must be positive on " + config.getName());
        }

        return limit;

    }

    @Override
    public void validateConfig(QueueConnectionConfig config) {

        partitionMode(config);
        maxInFlight(config);
        validateClientPair(config.getName(),
                resolveOptionClient(config, "producer", KafkaProducer.class),
                resolveOptionClient(config, "consumer", Consumer.class),
                "option");

        if (!config.hasOption("producer", "bootstrapServers")) {
            validateClientPair(config.getName(), defaultProducer, defaultConsumer, "default");
        }

        Object rawStore = config.getOption("delayedStore");

        if (rawStore != null && !(rawStore instanceof DelayedJobStore)) {
            throw new QueueException(
                    "Option 'delayedStore' on connection '" + config.getName()
                            + "' must implement DelayedJobStore, got: " + rawStore.getClass().getName()
            );
        }

        String storeClass = config.getString("delayedStoreClass", null);

        if (storeClass != null && !storeClass.isBlank()) {
            validateDelayedStoreClass(config.getName(), storeClass);
        }

        boolean requireDelayedStore = config.getBoolean("requireDelayedStore", false);

        if (requireDelayedStore && rawStore == null && (storeClass == null || storeClass.isBlank())
                && defaultDelayedJobStore == null && queueManager.getDelayedJobStore() == null) {
            throw new QueueException(
                    "Kafka connection '" + config.getName()
                            + "' requires an explicit 'delayedStore' (DelayedJobStore) configuration"
            );
        }

    }

    @SuppressWarnings("unchecked")
    private <T> T resolveOptionClient(QueueConnectionConfig config, String key, Class<T> expectedType) {

        Object raw = config.getOption(key);

        if (raw == null) {
            return null;
        }

        if (!expectedType.isInstance(raw)) {
            throw new QueueException(
                    "Option '" + key + "' on connection '" + config.getName()
                            + "' must be an instance of " + expectedType.getSimpleName()
                            + ", got: " + raw.getClass().getName()
            );
        }

        return (T) raw;

    }

    private void validateClientPair(String connectionName,
                                    KafkaProducer<String, String> producer,
                                    Consumer<String, String> consumer,
                                    String source) {

        if ((producer == null) != (consumer == null)) {
            throw new QueueException(
                    "Kafka connection '" + connectionName + "' must provide both " + source
                            + " 'producer' and 'consumer' together"
            );
        }

    }

    protected void validateDelayedStoreClass(String connectionName, String className) {

        try {

            Class<?> clazz = Class.forName(className);

            if (!DelayedJobStore.class.isAssignableFrom(clazz)) {
                throw new QueueException(
                        "Option 'delayedStoreClass' on connection '" + connectionName
                                + "' must implement DelayedJobStore: " + className
                );
            }

            if (clazz.isInterface() || Modifier.isAbstract(clazz.getModifiers())) {
                throw new QueueException(
                        "Option 'delayedStoreClass' on connection '" + connectionName
                                + "' must be a concrete class: " + className
                );
            }

            if (queueManager.resolveBean(clazz) == null) {
                clazz.getDeclaredConstructor();
            }

        } catch (QueueException e) {
            throw e;
        } catch (ClassNotFoundException e) {
            throw new QueueException("DelayedJobStore class not found on connection '" + connectionName + "': " + className, e);
        } catch (NoSuchMethodException e) {
            throw new QueueException("DelayedJobStore class must declare a no-arg constructor on connection '" + connectionName + "': " + className, e);
        }

    }

    private record ResolvedDelayedStore(DelayedJobStore store, boolean owned) {
    }

    private ResolvedDelayedStore resolveDelayedStoreWithOwnership(QueueConnectionConfig config) {

        Object rawStore = config.getOption("delayedStore");

        if (rawStore != null) {
            if (!(rawStore instanceof DelayedJobStore store)) {
                throw new QueueException(
                        "Option 'delayedStore' on connection '" + config.getName()
                                + "' must implement DelayedJobStore, got: " + rawStore.getClass().getName()
                );
            }

            return new ResolvedDelayedStore(store, false);
        }

        String storeClass = config.getString("delayedStoreClass", null);

        if (storeClass != null && !storeClass.isBlank()) {
            try {

                DelayedJobStore bean = queueManager.resolveBean(Class.forName(storeClass).asSubclass(DelayedJobStore.class));
                return bean == null ? new ResolvedDelayedStore(instantiateDelayedStore(storeClass), true)
                        : new ResolvedDelayedStore(bean, false);

            } catch (ClassNotFoundException | ClassCastException e) {
                throw new QueueException("Invalid delayed store class: " + storeClass, e);
            }
        }

        if (defaultDelayedJobStore != null) {
            return new ResolvedDelayedStore(defaultDelayedJobStore, false);
        }

        return new ResolvedDelayedStore(queueManager.getDelayedJobStore(), false);

    }

    protected DelayedJobStore resolveDelayedJobStore(QueueConnectionConfig config) {
        return resolveDelayedStoreWithOwnership(config).store();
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
