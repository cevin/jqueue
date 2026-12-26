package io.github.cevin.jqueue.spring.autoconfigure;

import io.github.cevin.jqueue.spring.adapter.SpringRedisClientAdapter;
import io.github.cevin.jqueue.spring.lifecycle.QueueWorkerLifecycle;
import io.github.cevin.jqueue.spring.listener.QueueConsumerRegistrar;

import io.github.cevin.jqueue.cloudflare.CloudflareQueueClient;
import io.github.cevin.jqueue.cloudflare.CloudflareQueueServiceProvider;
import io.github.cevin.jqueue.core.consumer.ConsumerRegistry;
import io.github.cevin.jqueue.core.admin.DefaultQueueAdmin;
import io.github.cevin.jqueue.core.tx.DispatchTransactionSupport;
import io.github.cevin.jqueue.core.failed.FailedJobProvider;
import io.github.cevin.jqueue.core.http.HttpTransport;
import io.github.cevin.jqueue.core.failed.InMemoryFailedJobProvider;
import io.github.cevin.jqueue.core.flow.InMemoryJobBatchRepository;
import io.github.cevin.jqueue.core.serialization.JacksonJobSerializer;
import io.github.cevin.jqueue.core.http.JdkHttpTransport;
import io.github.cevin.jqueue.core.flow.JobBatchRepository;
import io.github.cevin.jqueue.core.delay.DelayedJobStore;
import io.github.cevin.jqueue.core.lock.JobLockProvider;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import io.github.cevin.jqueue.core.spi.NamedQueueConnector;
import io.github.cevin.jqueue.core.admin.QueueAdmin;
import io.github.cevin.jqueue.core.QueueDispatcher;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;
import io.github.cevin.jqueue.core.worker.WorkerExecutorFactory;
import io.github.cevin.jqueue.core.worker.WorkerFactory;
import io.github.cevin.jqueue.core.worker.WorkerListener;
import io.github.cevin.jqueue.database.DatabaseQueueServiceProvider;
import io.github.cevin.jqueue.database.JdbcConnectionProvider;
import io.github.cevin.jqueue.rabbitmq.RabbitMqQueueServiceProvider;
import io.github.cevin.jqueue.redis.RedisClientAdapter;
import io.github.cevin.jqueue.redis.RedisLuaQueueServiceProvider;
import io.github.cevin.jqueue.redis.RedisStreamQueueServiceProvider;
import io.github.cevin.jqueue.rocketmq.RocketMqQueueServiceProvider;
import io.github.cevin.jqueue.sqs.SqsQueueServiceProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.sql.Connection;
import java.util.List;
import java.util.Map;

/**
 * Spring Boot 3 auto-configuration for JQueue.
 * Every core component is guarded by {@link ConditionalOnMissingBean} so users
 * can replace any part via standard Spring beans or custom {@link QueueServiceProvider} beans.
 */
@AutoConfiguration
@EnableConfigurationProperties(JQueueProperties.class)
@ConditionalOnProperty(prefix = "jqueue", name = "enabled", havingValue = "true", matchIfMissing = true)
public class JQueueAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public JobSerializer jqueueJobSerializer() {
        return new JacksonJobSerializer();
    }

    @Bean
    @ConditionalOnMissingBean
    public FailedJobProvider jqueueFailedJobProvider() {
        return new InMemoryFailedJobProvider();
    }

    @Bean
    @ConditionalOnMissingBean
    public JobBatchRepository jqueueBatchRepository() {
        return new InMemoryJobBatchRepository();
    }

    @Bean
    @ConditionalOnMissingBean
    public DispatchTransactionSupport jqueueTransactionSupport() {
        return SpringTxSupportBridge.create();
    }

    @Bean
    @ConditionalOnMissingBean
    public HttpTransport jqueueHttpTransport() {
        return new JdkHttpTransport();
    }

    @Bean
    @ConditionalOnMissingBean
    public ConsumerRegistry jqueueConsumerRegistry(JobSerializer serializer) {
        return new ConsumerRegistry(serializer);
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public QueueManager jqueueManager(JQueueProperties properties,
                                      JobSerializer serializer,
                                      ConsumerRegistry consumerRegistry,
                                      FailedJobProvider failedJobProvider,
                                      JobBatchRepository batchRepository,
                                      DispatchTransactionSupport transactionSupport,
                                      HttpTransport httpTransport,
                                      ApplicationContext applicationContext,
                                      ObjectProvider<JobLockProvider> jobLockProviderProvider,
                                      ObjectProvider<WorkerFactory> workerFactoryProvider,
                                      ObjectProvider<WorkerExecutorFactory> workerExecutorFactoryProvider,
                                      ObjectProvider<DelayedJobStore> delayedJobStoreProvider,
                                      ObjectProvider<List<QueueServiceProvider>> providers,
                                      ObjectProvider<List<NamedQueueConnector>> namedConnectors,
                                      ObjectProvider<List<WorkerListener>> listeners,
                                      ObjectProvider<List<QueueInterceptor>> interceptors) {

        QueueManager manager = new QueueManager(serializer);
        manager.setConsumerRegistry(consumerRegistry);
        manager.setFailedJobProvider(failedJobProvider);
        JobLockProvider jobLockProvider = jobLockProviderProvider.getIfAvailable();

        if (jobLockProvider != null) {
            manager.setJobLockProvider(jobLockProvider);
        } else if (properties.getLockProvider() != null && !properties.getLockProvider().isBlank()) {
            manager.registerJobLockProviderClass(properties.getLockProvider());
        }

        DelayedJobStore delayedJobStore = delayedJobStoreProvider.getIfAvailable();

        if (delayedJobStore != null) {
            manager.setDelayedJobStore(delayedJobStore);
        }

        manager.setBatchRepository(batchRepository);
        manager.setTransactionSupport(transactionSupport);
        manager.setHttpTransport(httpTransport);
        manager.setJobInitializer(applicationContext.getAutowireCapableBeanFactory()::autowireBean);
        manager.setBeanResolver(type -> applicationContext.getBeanProvider(type).getIfAvailable());

        if (properties.getHttpTransport() != null && !properties.getHttpTransport().isBlank()) {
            manager.registerHttpTransportClass(properties.getHttpTransport());
        }

        manager.setDefaultConnection(properties.getDefaultConnection());

        WorkerFactory customFactory = workerFactoryProvider.getIfAvailable();

        if (customFactory != null) {
            manager.setWorkerFactory(customFactory);
        }

        WorkerExecutorFactory customExecutorFactory = workerExecutorFactoryProvider.getIfAvailable();

        if (customExecutorFactory != null) {
            manager.setWorkerExecutorFactory(customExecutorFactory);
        }

        List<WorkerListener> listenerList = listeners.getIfAvailable();

        if (listenerList != null) {
            listenerList.forEach(manager::addWorkerListener);
        }

        List<QueueInterceptor> interceptorList = interceptors.getIfAvailable();

        if (interceptorList != null) {
            interceptorList.forEach(manager::addInterceptor);
        }

        List<QueueServiceProvider> providerList = providers.getIfAvailable();

        if (providerList != null) {
            providerList.forEach(manager::registerProvider);
        }

        List<NamedQueueConnector> connectorList = namedConnectors.getIfAvailable();

        if (connectorList != null) {
            connectorList.forEach(manager::addConnector);
        }

        for (Map.Entry<String, String> entry : properties.getDrivers().entrySet()) {
            manager.registerDriverClass(entry.getKey(), entry.getValue());
        }

        manager.boot();

        for (Map.Entry<String, JQueueProperties.ConnectionProperties> entry : properties.getConnections().entrySet()) {
            manager.addConnectionConfig(entry.getValue().toConfig(entry.getKey()));
        }

        manager.validateConfigurations();
        return manager;

    }

    @Bean
    @ConditionalOnMissingBean
    public QueueDispatcher jqueueDispatcher(QueueManager queueManager) {
        return new QueueDispatcher(queueManager);
    }

    @Bean
    @ConditionalOnMissingBean
    public QueueAdmin jqueueAdmin(QueueManager queueManager) {
        return new DefaultQueueAdmin(queueManager);
    }

    static final class SpringTxSupportBridge {
        private static final boolean SPRING_TX_PRESENT = isPresent();

        private SpringTxSupportBridge() {
        }

        private static boolean isPresent() {

            try {

                Class.forName("org.springframework.transaction.support.TransactionSynchronizationManager",
                        false, SpringTxSupportBridge.class.getClassLoader());
                return true;

            } catch (ClassNotFoundException e) {
                return false;
            }

        }

        static DispatchTransactionSupport create() {
            if (!SPRING_TX_PRESENT) {
                return DispatchTransactionSupport.immediate();
            }

            return SpringTxAfterCommitSupport.INSTANCE;
        }
    }

    static final class SpringTxAfterCommitSupport implements DispatchTransactionSupport {
        static final SpringTxAfterCommitSupport INSTANCE = new SpringTxAfterCommitSupport();

        @Override
        public void runAfterCommit(Runnable action) {

            if (org.springframework.transaction.support.TransactionSynchronizationManager.isSynchronizationActive()) {
                org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
                        new org.springframework.transaction.support.TransactionSynchronization() {
                            @Override
                            public void afterCommit() {
                                action.run();
                            }
                        }
                );
            } else {
                action.run();
            }

        }
    }

    @Bean
    @ConditionalOnMissingBean
    public QueueWorkerLifecycle jqueueWorkerLifecycle(QueueManager queueManager, JQueueProperties properties) {
        return new QueueWorkerLifecycle(queueManager, properties);
    }

    @Bean
    @ConditionalOnMissingBean
    public QueueConsumerRegistrar jqueueConsumerRegistrar(ApplicationContext applicationContext,
                                                            QueueManager queueManager,
                                                            QueueWorkerLifecycle workerLifecycle,
                                                            JQueueProperties properties) {
        return new QueueConsumerRegistrar(applicationContext, queueManager, workerLifecycle, properties);
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(DatabaseQueueServiceProvider.class)
    static class DatabaseDriverAutoConfiguration {
        @Bean
        @ConditionalOnMissingBean(name = "databaseQueueServiceProvider")
        public QueueServiceProvider databaseQueueServiceProvider(
                ObjectProvider<io.github.cevin.jqueue.database.DatabaseJobStore> jobStore,
                ObjectProvider<JdbcConnectionProvider> connectionProvider,
                ObjectProvider<DataSource> dataSource,
                ObjectProvider<Connection> connection) {

            io.github.cevin.jqueue.database.DatabaseJobStore customStore = jobStore.getIfAvailable();
            JdbcConnectionProvider resolved = connectionProvider.getIfAvailable();

            if (resolved == null) {
                DataSource ds = dataSource.getIfAvailable();

                if (ds != null) {
                    resolved = SpringJdbcConnectionAdapter.wrap(ds);
                } else {
                    Connection conn = connection.getIfAvailable();

                    if (conn != null) {
                        resolved = JdbcConnectionProvider.fromConnection(conn);
                    }
                }
            }

            return new DatabaseQueueServiceProvider(resolved, customStore, false);

        }
    }

    /**
     * Bridges Spring's {@code DataSourceUtils} without making {@code spring-jdbc} mandatory.
     */
    static final class SpringJdbcConnectionAdapter {
        private static final boolean SPRING_JDBC_PRESENT = isSpringJdbcPresent();

        private SpringJdbcConnectionAdapter() {
        }

        private static boolean isSpringJdbcPresent() {

            try {

                Class.forName("org.springframework.jdbc.datasource.DataSourceUtils",
                        false, SpringJdbcConnectionAdapter.class.getClassLoader());
                return true;

            } catch (ClassNotFoundException e) {
                return false;
            }

        }

        static JdbcConnectionProvider wrap(DataSource dataSource) {
            if (SPRING_JDBC_PRESENT) {
                return SpringTxAwareJdbcConnectionProvider.of(dataSource);
            }

            return JdbcConnectionProvider.fromDataSource(dataSource);
        }
    }

    static final class SpringTxAwareJdbcConnectionProvider {
        private SpringTxAwareJdbcConnectionProvider() {
        }

        static JdbcConnectionProvider of(DataSource dataSource) {
            return new JdbcConnectionProvider() {
                @Override
                public Connection getConnection() {
                    return org.springframework.jdbc.datasource.DataSourceUtils.getConnection(dataSource);
                }

                @Override
                public void releaseConnection(Connection connection) {
                    org.springframework.jdbc.datasource.DataSourceUtils.releaseConnection(connection, dataSource);
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(RedisLuaQueueServiceProvider.class)
    static class RedisLuaDriverAutoConfiguration {
        @Bean
        @ConditionalOnMissingBean(name = "redisLuaQueueServiceProvider")
        public QueueServiceProvider redisLuaQueueServiceProvider(
                ObjectProvider<RedisClientAdapter> redisClientAdapter,
                ApplicationContext applicationContext) {

            RedisClientAdapter adapter = RedisAdapterSupport.resolve(redisClientAdapter, applicationContext);
            return new RedisLuaQueueServiceProvider(adapter);

        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(RedisStreamQueueServiceProvider.class)
    static class RedisStreamDriverAutoConfiguration {
        @Bean
        @ConditionalOnMissingBean(name = "redisStreamQueueServiceProvider")
        public QueueServiceProvider redisStreamQueueServiceProvider(
                ObjectProvider<RedisClientAdapter> redisClientAdapter,
                ApplicationContext applicationContext) {

            RedisClientAdapter adapter = RedisAdapterSupport.resolve(redisClientAdapter, applicationContext);
            return new RedisStreamQueueServiceProvider(adapter);

        }
    }

    static final class RedisAdapterSupport {
        private RedisAdapterSupport() {
        }

        static RedisClientAdapter resolve(ObjectProvider<RedisClientAdapter> redisClientAdapter,
                                          ApplicationContext applicationContext) {

            RedisClientAdapter adapter = redisClientAdapter.getIfAvailable();

            if (adapter == null) {
                adapter = SpringRedisConnectionBridge.resolveFromContext(applicationContext);
            }

            return adapter;

        }
    }

    /**
     * Bridges Spring Data Redis's {@code RedisConnectionFactory} without making
     * {@code spring-data-redis} mandatory for non-Redis applications.
     */
    static final class SpringRedisConnectionBridge {
        private static final boolean SPRING_DATA_REDIS_PRESENT = isPresent();

        private SpringRedisConnectionBridge() {
        }

        private static boolean isPresent() {

            try {

                Class.forName("org.springframework.data.redis.connection.RedisConnectionFactory",
                        false, SpringRedisConnectionBridge.class.getClassLoader());
                return true;

            } catch (ClassNotFoundException e) {
                return false;
            }

        }

        static RedisClientAdapter resolveFromContext(ApplicationContext context) {
            if (!SPRING_DATA_REDIS_PRESENT) {
                return null;
            }

            return SpringRedisFactoryLookup.lookup(context);
        }
    }

    static final class SpringRedisFactoryLookup {
        private SpringRedisFactoryLookup() {
        }

        static RedisClientAdapter lookup(ApplicationContext context) {
            org.springframework.data.redis.connection.RedisConnectionFactory factory =
                    context.getBeanProvider(org.springframework.data.redis.connection.RedisConnectionFactory.class)
                            .getIfAvailable();
            return factory == null ? null : new SpringRedisClientAdapter(factory);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(RabbitMqQueueServiceProvider.class)
    static class RabbitMqDriverAutoConfiguration {
        @Bean
        @ConditionalOnMissingBean(name = "rabbitMqQueueServiceProvider")
        public QueueServiceProvider rabbitMqQueueServiceProvider(
                ObjectProvider<com.rabbitmq.client.Connection> rabbitConnection,
                ObjectProvider<com.rabbitmq.client.ConnectionFactory> rabbitConnectionFactory) {

            com.rabbitmq.client.Connection conn = rabbitConnection.getIfAvailable();

            if (conn == null) {
                com.rabbitmq.client.ConnectionFactory factory = rabbitConnectionFactory.getIfAvailable();

                if (factory != null) {
                    try {
                        conn = factory.newConnection();
                    } catch (Exception e) {
                        throw new io.github.cevin.jqueue.core.QueueException(
                                "Failed to obtain RabbitMQ Connection from Spring ConnectionFactory bean", e);
                    }
                }
            }

            return new RabbitMqQueueServiceProvider(conn);

        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(RocketMqQueueServiceProvider.class)
    static class RocketMqDriverAutoConfiguration {
        @Bean
        @ConditionalOnMissingBean(name = "rocketMqQueueServiceProvider")
        public QueueServiceProvider rocketMqQueueServiceProvider(
                ObjectProvider<org.apache.rocketmq.client.producer.DefaultMQProducer> producer,
                ObjectProvider<org.apache.rocketmq.client.consumer.DefaultLitePullConsumer> consumer) {
            return new RocketMqQueueServiceProvider(producer.getIfAvailable(), consumer.getIfAvailable());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(SqsQueueServiceProvider.class)
    static class SqsDriverAutoConfiguration {
        @Bean
        @ConditionalOnMissingBean(name = "sqsQueueServiceProvider")
        public QueueServiceProvider sqsQueueServiceProvider(
                ObjectProvider<io.github.cevin.jqueue.sqs.SqsOperations> sqsOperations,
                ApplicationContext applicationContext) {

            io.github.cevin.jqueue.sqs.SqsOperations ops = sqsOperations.getIfAvailable();

            if (ops != null) {
                return new SqsQueueServiceProvider(ops);
            }

            return AwsSdkClientLookup.createProvider(applicationContext);

        }
    }

    static final class AwsSdkClientLookup {
        private static final boolean AWS_SDK_PRESENT = isPresent();

        private AwsSdkClientLookup() {
        }

        private static boolean isPresent() {

            try {

                Class.forName("software.amazon.awssdk.services.sqs.SqsClient",
                        false, AwsSdkClientLookup.class.getClassLoader());
                return true;

            } catch (ClassNotFoundException e) {
                return false;
            }

        }

        static QueueServiceProvider createProvider(ApplicationContext context) {
            if (!AWS_SDK_PRESENT) {
                return new SqsQueueServiceProvider();
            }

            try {

                Class<?> sqsClientClass = Class.forName("software.amazon.awssdk.services.sqs.SqsClient");
                Object client = context.getBeanProvider(sqsClientClass).getIfAvailable();

                if (client != null) {
                    Class<?> adapterClass = Class.forName("io.github.cevin.jqueue.sqs.AwsSdkSqsAdapter");
                    io.github.cevin.jqueue.sqs.SqsOperations ops = (io.github.cevin.jqueue.sqs.SqsOperations)
                            adapterClass.getDeclaredConstructor(sqsClientClass, boolean.class).newInstance(client, false);
                    return new SqsQueueServiceProvider(ops);
                }

            } catch (Exception ex) {
                org.slf4j.LoggerFactory.getLogger(JQueueAutoConfiguration.class)
                        .warn("Failed to initialize AwsSdkSqsAdapter from SqsClient bean, falling back to SimpleSqsHttpClient: {}",
                                ex.getMessage(), ex);
            }
            return new SqsQueueServiceProvider();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(CloudflareQueueServiceProvider.class)
    static class CloudflareDriverAutoConfiguration {
        @Bean
        @ConditionalOnMissingBean(name = "cloudflareQueueServiceProvider")
        public QueueServiceProvider cloudflareQueueServiceProvider(
                ObjectProvider<CloudflareQueueClient> cloudflareClient) {
            return new CloudflareQueueServiceProvider(cloudflareClient.getIfAvailable());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "io.github.cevin.jqueue.mns.AliyunMnsQueueServiceProvider")
    static class AliyunMnsDriverAutoConfiguration {
        @Bean
        @ConditionalOnMissingBean(name = "aliyunMnsQueueServiceProvider")
        public QueueServiceProvider aliyunMnsQueueServiceProvider(ApplicationContext context) {
            return AliyunMnsClientLookup.createProvider(context);
        }
    }

    static final class AliyunMnsClientLookup {
        private AliyunMnsClientLookup() {
        }

        static QueueServiceProvider createProvider(ApplicationContext context) {

            io.github.cevin.jqueue.mns.AliyunMnsClient client =
                    context.getBeanProvider(io.github.cevin.jqueue.mns.AliyunMnsClient.class).getIfAvailable();
            return new io.github.cevin.jqueue.mns.AliyunMnsQueueServiceProvider(client);

        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "io.github.cevin.jqueue.kafka.KafkaQueueServiceProvider")
    static class KafkaDriverAutoConfiguration {
        @Bean
        @ConditionalOnMissingBean(name = "kafkaQueueServiceProvider")
        public QueueServiceProvider kafkaQueueServiceProvider(
                ApplicationContext context,
                ObjectProvider<DelayedJobStore> delayedJobStoreProvider) {
            return KafkaClientLookup.createProvider(context, delayedJobStoreProvider.getIfAvailable());
        }
    }

    static final class KafkaClientLookup {
        private KafkaClientLookup() {
        }

        @SuppressWarnings("unchecked")
        static QueueServiceProvider createProvider(ApplicationContext context, DelayedJobStore delayedStore) {

            org.springframework.core.ResolvableType producerType =
                    org.springframework.core.ResolvableType.forClassWithGenerics(
                            org.apache.kafka.clients.producer.KafkaProducer.class, String.class, String.class);
            org.springframework.core.ResolvableType consumerType =
                    org.springframework.core.ResolvableType.forClassWithGenerics(
                            org.apache.kafka.clients.consumer.KafkaConsumer.class, String.class, String.class);

            org.apache.kafka.clients.producer.KafkaProducer<String, String> producer =
                    (org.apache.kafka.clients.producer.KafkaProducer<String, String>)
                            context.getBeanProvider(producerType).getIfAvailable();
            org.apache.kafka.clients.consumer.KafkaConsumer<String, String> consumer =
                    (org.apache.kafka.clients.consumer.KafkaConsumer<String, String>)
                            context.getBeanProvider(consumerType).getIfAvailable();
            return new io.github.cevin.jqueue.kafka.KafkaQueueServiceProvider(producer, consumer, delayedStore);

        }
    }
}
