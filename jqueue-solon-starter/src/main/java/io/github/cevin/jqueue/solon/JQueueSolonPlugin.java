package io.github.cevin.jqueue.solon;

import io.github.cevin.jqueue.core.consumer.ConsumerRegistry;
import io.github.cevin.jqueue.core.admin.DefaultQueueAdmin;
import io.github.cevin.jqueue.core.tx.DispatchTransactionSupport;
import io.github.cevin.jqueue.core.failed.FailedJobProvider;
import io.github.cevin.jqueue.core.failed.InMemoryFailedJobProvider;
import io.github.cevin.jqueue.core.serialization.JacksonJobSerializer;
import io.github.cevin.jqueue.core.flow.JobBatchRepository;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.delay.DelayedJobStore;
import io.github.cevin.jqueue.core.lock.JobLockProvider;
import io.github.cevin.jqueue.core.lock.LockOptions;
import io.github.cevin.jqueue.core.lock.LockStore;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import io.github.cevin.jqueue.core.spi.NamedQueueConnector;
import io.github.cevin.jqueue.core.admin.QueueAdmin;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.QueueDispatcher;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;
import io.github.cevin.jqueue.core.worker.QueueWorker;
import io.github.cevin.jqueue.core.worker.WorkerExecutorFactory;
import io.github.cevin.jqueue.core.worker.WorkerFactory;
import io.github.cevin.jqueue.core.worker.WorkerListener;
import io.github.cevin.jqueue.core.worker.WorkerOptions;
import org.noear.solon.core.AppContext;
import org.noear.solon.core.BeanWrap;
import org.noear.solon.core.Plugin;
import org.noear.solon.core.Props;
import org.noear.solon.core.event.AppLoadEndEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Solon 3.x plugin for JQueue.
 * Wires {@link QueueManager}, {@link QueueDispatcher}, optional driver providers,
 * {@link QueueConsumer} beans, {@link QueueListener} methods, {@link QueueInterceptor} callbacks,
 * and gracefully drains workers on {@link #stop()}.
 */
public class JQueueSolonPlugin implements Plugin {

    private static final Logger log = LoggerFactory.getLogger(JQueueSolonPlugin.class);

    private QueueManager queueManager;
    private final List<QueueWorker> workers = Collections.synchronizedList(new ArrayList<>());
    private final Set<String> registeredTargets = ConcurrentHashMap.newKeySet();

    @Override
    public void start(AppContext context) {

        Props cfg = context.cfg();

        if (!cfg.getBool("jqueue.enabled", true)) {
            return;
        }

        JobSerializer serializer = context.getBean(JobSerializer.class);

        if (serializer == null) {
            serializer = new JacksonJobSerializer();
        }

        FailedJobProvider failedJobProvider = context.getBean(FailedJobProvider.class);

        if (failedJobProvider == null) {
            failedJobProvider = new InMemoryFailedJobProvider();
        }

        ConsumerRegistry consumerRegistry = context.getBean(ConsumerRegistry.class);

        if (consumerRegistry == null) {
            consumerRegistry = new ConsumerRegistry(serializer);
        }

        queueManager = context.getBean(QueueManager.class);

        boolean configureDrivers = queueManager == null;

        if (configureDrivers) {
            queueManager = new QueueManager(serializer);
            queueManager.setConsumerRegistry(consumerRegistry);
            queueManager.setFailedJobProvider(failedJobProvider);
            queueManager.setDefaultConnection(cfg.get("jqueue.default-connection", "sync"));

            WorkerFactory workerFactory = context.getBean(WorkerFactory.class);

            if (workerFactory != null) {
                queueManager.setWorkerFactory(workerFactory);
            }

            WorkerExecutorFactory executorFactory = context.getBean(WorkerExecutorFactory.class);

            if (executorFactory != null) {
                queueManager.setWorkerExecutorFactory(executorFactory);
            }

            JobLockProvider lockProvider = context.getBean(JobLockProvider.class);

            if (lockProvider != null) {
                queueManager.setJobLockProvider(lockProvider);
            } else {
                String lockProviderClass = cfg.get("jqueue.lock-provider", null);

                if (lockProviderClass != null && !lockProviderClass.isBlank()) {
                    queueManager.registerJobLockProviderClass(lockProviderClass);
                }
            }

            DelayedJobStore delayedJobStore = context.getBean(DelayedJobStore.class);

            if (delayedJobStore != null) {
                queueManager.setDelayedJobStore(delayedJobStore);
            }

            JobBatchRepository batchRepo = context.getBean(JobBatchRepository.class);

            if (batchRepo != null) {
                queueManager.setBatchRepository(batchRepo);
            }

            DispatchTransactionSupport txSupport = context.getBean(DispatchTransactionSupport.class);

            if (txSupport != null) {
                queueManager.setTransactionSupport(txSupport);
            }

            io.github.cevin.jqueue.core.http.HttpTransport httpTransport =
                    context.getBean(io.github.cevin.jqueue.core.http.HttpTransport.class);

            if (httpTransport != null) {
                queueManager.setHttpTransport(httpTransport);
            }

            String httpTransportClass = cfg.get("jqueue.http-transport", null);

            if (httpTransportClass != null && !httpTransportClass.isBlank()) {
                queueManager.registerHttpTransportClass(httpTransportClass);
            }

            queueManager.setJobInitializer(context::beanInject);
            queueManager.setBeanResolver(context::getBean);

            context.wrapAndPut(QueueManager.class, queueManager);
        }

        QueueDispatcher dispatcher = context.getBean(QueueDispatcher.class);

        if (dispatcher == null) {
            dispatcher = new QueueDispatcher(queueManager);
            context.wrapAndPut(QueueDispatcher.class, dispatcher);
        }

        QueueAdmin admin = context.getBean(QueueAdmin.class);

        if (admin == null) {
            admin = new DefaultQueueAdmin(queueManager);
            context.wrapAndPut(QueueAdmin.class, admin);
        }

        boolean autoStart = cfg.getBool("jqueue.auto-start-workers", true);
        int defaultConcurrency = cfg.getInt("jqueue.worker.concurrency", 1);
        long defaultSleepMillis = cfg.getLong("jqueue.worker.sleep-millis", 200L);
        int defaultMaxTries = cfg.getInt("jqueue.worker.max-tries", 1);
        long defaultBackoffSeconds = cfg.getLong("jqueue.worker.backoff-seconds", 0L);
        boolean exponentialBackoff = cfg.getBool("jqueue.worker.exponential-backoff", false);
        long shutdownTimeoutSeconds = cfg.getLong("jqueue.worker.shutdown-timeout-seconds", 10L);
        boolean defaultVirtualThreads = cfg.getBool("jqueue.worker.virtual-threads",
                cfg.getBool("jqueue.worker.virtualThreads", false));

        context.onEvent(AppLoadEndEvent.class, event -> {
            if (configureDrivers) {
                registerOptionalClasspathDrivers(context, queueManager);
                registerCustomDriversFromConfig(cfg, queueManager);
            }

            // Collect extension beans after all components are registered
            for (QueueServiceProvider provider : context.getBeansOfType(QueueServiceProvider.class)) {
                queueManager.registerProvider(provider);
            }

            for (NamedQueueConnector connector : context.getBeansOfType(NamedQueueConnector.class)) {
                queueManager.addConnector(connector);
            }

            for (WorkerListener listener : context.getBeansOfType(WorkerListener.class)) {
                queueManager.addWorkerListener(listener);
            }

            for (QueueInterceptor interceptor : context.getBeansOfType(QueueInterceptor.class)) {
                queueManager.addInterceptor(interceptor);
            }

            if (queueManager.getJobLockProvider() == null) {
                JobLockProvider lateLockProvider = context.getBean(JobLockProvider.class);

                if (lateLockProvider != null) {
                    queueManager.setJobLockProvider(lateLockProvider);
                }
            }

            if (queueManager.getDelayedJobStore() == null) {
                DelayedJobStore lateDelayedStore = context.getBean(DelayedJobStore.class);

                if (lateDelayedStore != null) {
                    queueManager.setDelayedJobStore(lateDelayedStore);
                }
            }

            queueManager.boot();
            registerConnectionsFromConfig(cfg, queueManager);
            configureLocks(cfg, queueManager);
            queueManager.validateConfigurations();

            // Register QueueConsumer beans
            for (QueueConsumer<?> consumer : context.getBeansOfType(QueueConsumer.class)) {
                String target = consumer.connection() == null || consumer.connection().isBlank()
                        ? queueManager.getDefaultConnection() : consumer.connection();
                queueManager.getConsumerRegistry().registerListener(target, consumer.queue(), consumer);
                WorkerOptions options = resolveWorkerOptions(
                        cfg,
                        consumer.connection(),
                        consumer.queue(),
                        consumer.concurrency() > 0 ? consumer.concurrency() : null,
                        consumer.sleepMillis() >= 0L ? consumer.sleepMillis() : null,
                        null, null,
                        consumer.threadType().toVirtualThreadsOverride(),
                        defaultConcurrency, defaultSleepMillis, defaultMaxTries,
                        defaultBackoffSeconds, exponentialBackoff, shutdownTimeoutSeconds, defaultVirtualThreads
                );
                registerWorker(consumer.connection(), consumer.queue(), options);
            }

            // Register @QueueListener methods
            context.beanForeach(wrap -> {
                Object bean = wrap.get(true);

                if (bean == null) {
                    return;
                }

                Class<?> clz = wrap.clz();

                for (Method method : clz.getDeclaredMethods()) {
                    QueueListener ann = method.getAnnotation(QueueListener.class);

                    if (ann == null) {
                        continue;
                    }

                    registerMethodListener(cfg, bean, clz, method, ann,
                            defaultConcurrency, defaultSleepMillis, defaultMaxTries,
                            defaultBackoffSeconds, exponentialBackoff, shutdownTimeoutSeconds, defaultVirtualThreads);
                }
            });

            registerConfiguredQueueWorkers(cfg, defaultConcurrency, defaultSleepMillis, defaultMaxTries,
                    defaultBackoffSeconds, exponentialBackoff, shutdownTimeoutSeconds, defaultVirtualThreads);

            if (autoStart) {
                List<QueueWorker> snapshot;

                synchronized (workers) {
                    snapshot = new ArrayList<>(workers);
                }

                for (QueueWorker worker : snapshot) {
                    worker.start();
                }

                log.info("JQueue Solon plugin started {} worker(s)", snapshot.size());
            }
        });

    }

    private void registerConfiguredQueueWorkers(Props cfg,
                                                int defaultConcurrency,
                                                long defaultSleepMillis,
                                                int defaultMaxTries,
                                                long defaultBackoffSeconds,
                                                boolean exponentialBackoff,
                                                long shutdownTimeoutSeconds,
                                                boolean defaultVirtualThreads) {

        Props connections = cfg.getProp("jqueue.connections");

        if (connections == null || connections.isEmpty()) {
            return;
        }

        Set<String> connNames = new java.util.LinkedHashSet<>();

        for (String key : connections.stringPropertyNames()) {
            int dot = key.indexOf('.');

            if (dot > 0) {
                connNames.add(key.substring(0, dot));
            }
        }

        for (String connName : connNames) {
            Props queuesProps = cfg.getProp("jqueue.connections." + connName + ".queues");

            if (queuesProps == null || queuesProps.isEmpty()) {
                continue;
            }

            Set<String> queueNames = new java.util.LinkedHashSet<>();

            for (String key : queuesProps.stringPropertyNames()) {
                int dot = key.indexOf('.');

                if (dot > 0) {
                    queueNames.add(key.substring(0, dot));
                }
            }

            for (String queueName : queueNames) {
                Props queueOverrides = cfg.getProp("jqueue.connections." + connName + ".queues." + queueName);

                if (!resolveBoolean(queueOverrides, null, "auto-start", "autoStart", true)) {
                    continue;
                }

                WorkerOptions options = resolveWorkerOptions(
                        cfg, connName, queueName, null, null, null, null, null,
                        defaultConcurrency, defaultSleepMillis, defaultMaxTries,
                        defaultBackoffSeconds, exponentialBackoff, shutdownTimeoutSeconds, defaultVirtualThreads
                );
                registerWorker(connName, queueName, options);
            }
        }

    }

    private WorkerOptions resolveWorkerOptions(Props cfg,
                                               String connectionName,
                                               String queueName,
                                               Integer explicitConcurrency,
                                               Long explicitSleepMillis,
                                               Integer explicitMaxTries,
                                               Duration explicitBackoff,
                                               Boolean explicitVirtualThreads,
                                               int defaultConcurrency,
                                               long defaultSleepMillis,
                                               int defaultMaxTries,
                                               long defaultBackoffSeconds,
                                               boolean defaultExponentialBackoff,
                                               long defaultShutdownTimeoutSeconds,
                                               boolean defaultVirtualThreads) {

        String resolvedConnection = (connectionName == null || connectionName.isBlank())
                ? queueManager.getDefaultConnection() : connectionName;
        String resolvedQueue = (queueName == null || queueName.isBlank()) ? "default" : queueName;

        Props connWorker = cfg.getProp("jqueue.connections." + resolvedConnection + ".worker");
        Props queueWorker = cfg.getProp("jqueue.connections." + resolvedConnection + ".queues." + resolvedQueue);

        int concurrency = (explicitConcurrency != null && explicitConcurrency > 0)
                ? explicitConcurrency
                : resolvePositiveInt(queueWorker, connWorker, "concurrency", defaultConcurrency);
        long sleepMillis = (explicitSleepMillis != null && explicitSleepMillis >= 0L)
                ? explicitSleepMillis
                : resolveNonNegativeLong(queueWorker, connWorker, "sleep-millis", "sleepMillis", defaultSleepMillis);
        int maxTries = (explicitMaxTries != null && explicitMaxTries > 0)
                ? explicitMaxTries
                : resolvePositiveInt(queueWorker, connWorker, "max-tries", "maxTries", defaultMaxTries);
        Duration backoff = (explicitBackoff != null && !explicitBackoff.isZero())
                ? explicitBackoff
                : Duration.ofSeconds(resolveNonNegativeLong(
                        queueWorker, connWorker, "backoff-seconds", "backoffSeconds", defaultBackoffSeconds));
        boolean exponentialBackoff = resolveBoolean(
                queueWorker, connWorker, "exponential-backoff", "exponentialBackoff", defaultExponentialBackoff);
        long shutdownTimeoutSeconds = resolvePositiveLong(
                queueWorker, connWorker, "shutdown-timeout-seconds", "shutdownTimeoutSeconds", defaultShutdownTimeoutSeconds);
        boolean virtualThreads = explicitVirtualThreads != null
                ? explicitVirtualThreads
                : resolveBoolean(queueWorker, connWorker, "virtual-threads", "virtualThreads", defaultVirtualThreads);

        return WorkerOptions.builder()
                .concurrency(concurrency)
                .sleep(Duration.ofMillis(sleepMillis))
                .maxTries(maxTries)
                .backoff(backoff)
                .exponentialBackoff(exponentialBackoff)
                .shutdownTimeout(Duration.ofSeconds(shutdownTimeoutSeconds))
                .virtualThreads(virtualThreads)
                .build();

    }

    private int resolvePositiveInt(Props first, Props second, String key, int fallback) {
        return resolvePositiveInt(first, second, key, key, fallback);
    }

    private int resolvePositiveInt(Props first, Props second, String kebabKey, String camelKey, int fallback) {

        String val = firstNonBlank(first, second, kebabKey, camelKey);

        if (val != null) {
            int parsed = Integer.parseInt(val.trim());

            if (parsed > 0) {
                return parsed;
            }
        }

        return fallback;

    }

    private long resolveNonNegativeLong(Props first, Props second, String kebabKey, String camelKey, long fallback) {

        String val = firstNonBlank(first, second, kebabKey, camelKey);

        if (val != null) {
            long parsed = Long.parseLong(val.trim());

            if (parsed >= 0L) {
                return parsed;
            }
        }

        return fallback;

    }

    private long resolvePositiveLong(Props first, Props second, String kebabKey, String camelKey, long fallback) {

        String val = firstNonBlank(first, second, kebabKey, camelKey);

        if (val != null) {
            long parsed = Long.parseLong(val.trim());

            if (parsed > 0L) {
                return parsed;
            }
        }

        return fallback;

    }

    private boolean resolveBoolean(Props first, Props second, String kebabKey, String camelKey, boolean fallback) {

        String val = firstNonBlank(first, second, kebabKey, camelKey);
        return val != null ? Boolean.parseBoolean(val.trim()) : fallback;

    }

    private String firstNonBlank(Props first, Props second, String kebabKey, String camelKey) {

        String val = getPropValue(first, kebabKey, camelKey);
        return val != null ? val : getPropValue(second, kebabKey, camelKey);

    }

    private String getPropValue(Props props, String kebabKey, String camelKey) {

        if (props == null || props.isEmpty()) {
            return null;
        }

        String val = props.get(kebabKey);

        if (val == null || val.isBlank()) {
            val = props.get(camelKey);
        }

        return (val == null || val.isBlank()) ? null : val;

    }

    private void registerMethodListener(Props cfg,
                                        Object bean,
                                        Class<?> clz,
                                        Method method,
                                        QueueListener ann,
                                        int defaultConcurrency,
                                        long defaultSleepMillis,
                                        int defaultMaxTries,
                                        long defaultBackoffSeconds,
                                        boolean exponentialBackoff,
                                        long shutdownTimeoutSeconds,
                                        boolean defaultVirtualThreads) {

        method.setAccessible(true);
        String declaredName = ann.name().isBlank() ? ann.handler() : ann.name();
        String handlerName = declaredName.isBlank() ? clz.getName() + "#" + method.getName() : declaredName;
        String connection = ann.connection().isBlank() ? null : ann.connection();
        Class<?>[] params = method.getParameterTypes();
        Class<?> payloadType = resolvePayloadType(params);
        WorkerOptions options = resolveWorkerOptions(
                cfg,
                connection,
                ann.queue(),
                ann.concurrency() > 0 ? ann.concurrency() : null,
                ann.sleepMillis() >= 0L ? ann.sleepMillis() : null,
                null, null,
                ann.threadType().toVirtualThreadsOverride(),
                defaultConcurrency, defaultSleepMillis, defaultMaxTries,
                defaultBackoffSeconds, exponentialBackoff, shutdownTimeoutSeconds, defaultVirtualThreads
        );
        Integer maxTries = ann.maxTries() > 0 ? ann.maxTries() : null;
        Duration backoff = ann.backoffSeconds() > 0 ? Duration.ofSeconds(ann.backoffSeconds()) : Duration.ZERO;

        QueueConsumer<Object> consumer = new QueueConsumer<>() {
            @Override
            public String handlerName() {
                return handlerName;
            }

            @Override
            public String queue() {
                return ann.queue();
            }

            @Override
            public String connection() {
                return connection;
            }

            @Override
            @SuppressWarnings("unchecked")
            public Class<Object> payloadType() {

                return (Class<Object>) payloadType;
            }

            @Override
            public Integer maxTries() {
                return maxTries;
            }

            @Override
            public Duration backoff() {
                return backoff;
            }

            @Override
            public void handle(Object payload, JobContext context) throws Exception {

                try {

                    if (params.length == 0) {
                        method.invoke(bean);
                    } else if (params.length == 1) {
                        if (JobContext.class.isAssignableFrom(params[0])) {
                            method.invoke(bean, context);
                        } else {
                            method.invoke(bean, payload);
                        }
                    } else if (params.length == 2) {
                        if (JobContext.class.isAssignableFrom(params[0])) {
                            method.invoke(bean, context, payload);
                        } else {
                            method.invoke(bean, payload, context);
                        }
                    } else {
                        throw new IllegalStateException("@QueueListener supports at most 2 parameters: " + method);
                    }

                } catch (InvocationTargetException e) {
                    Throwable target = e.getTargetException();

                    if (target instanceof Exception ex) {
                        throw ex;
                    }

                    throw new RuntimeException(target);
                }

            }
        };

        String routeConnection = connection == null ? queueManager.getDefaultConnection() : connection;
        queueManager.getConsumerRegistry().registerListener(routeConnection, ann.queue(), consumer, ann.jobs());

        if (ann.autoStart()) {
            registerWorker(connection, ann.queue(), options);
        }

    }

    private Class<?> resolvePayloadType(Class<?>[] params) {

        if (params.length == 0) {
            return Void.class;
        }

        if (params.length == 1) {
            return JobContext.class.isAssignableFrom(params[0]) ? Void.class : params[0];
        }

        return JobContext.class.isAssignableFrom(params[0]) ? params[1] : params[0];

    }

    private void registerWorker(String connectionName, String queueName, WorkerOptions options) {

        String resolvedConnection = (connectionName == null || connectionName.isBlank())
                ? queueManager.getDefaultConnection() : connectionName;
        String resolvedQueue = (queueName == null || queueName.isBlank()) ? "default" : queueName;

        QueueConnectionConfig cfg = queueManager.getConnectionConfig(resolvedConnection);
        String driver = cfg != null ? cfg.getDriver() : resolvedConnection;

        if ("sync".equalsIgnoreCase(driver)) {
            return;
        }

        String key = resolvedConnection + "::" + resolvedQueue;

        if (!registeredTargets.add(key)) {
            return;
        }

        workers.add(queueManager.createWorker(resolvedConnection, resolvedQueue, options));

    }

    private void registerOptionalClasspathDrivers(AppContext context, QueueManager manager) {

        tryRegisterProvider(manager, "io.github.cevin.jqueue.database.DatabaseQueueServiceProvider",
                () -> {
                    io.github.cevin.jqueue.database.DatabaseJobStore store =
                            context.getBean(io.github.cevin.jqueue.database.DatabaseJobStore.class);
                    io.github.cevin.jqueue.database.JdbcConnectionProvider cp =
                            context.getBean(io.github.cevin.jqueue.database.JdbcConnectionProvider.class);

                    if (cp == null) {
                        DataSource ds = context.getBean(DataSource.class);

                        if (ds != null) {
                            cp = io.github.cevin.jqueue.database.JdbcConnectionProvider.fromDataSource(ds);
                        } else {
                            java.sql.Connection conn = context.getBean(java.sql.Connection.class);

                            if (conn != null) {
                                cp = io.github.cevin.jqueue.database.JdbcConnectionProvider.fromConnection(conn);
                            }
                        }
                    }

                    return new io.github.cevin.jqueue.database.DatabaseQueueServiceProvider(cp, store, false);
                });
        tryRegisterProvider(manager, "io.github.cevin.jqueue.redis.RedisLuaQueueServiceProvider",
                () -> {
                    io.github.cevin.jqueue.redis.RedisClientAdapter adapter =
                            context.getBean(io.github.cevin.jqueue.redis.RedisClientAdapter.class);

                    if (adapter != null) {
                        return new io.github.cevin.jqueue.redis.RedisLuaQueueServiceProvider(adapter);
                    }

                    redis.clients.jedis.JedisPool pool = context.getBean(redis.clients.jedis.JedisPool.class);
                    return pool != null
                            ? new io.github.cevin.jqueue.redis.RedisLuaQueueServiceProvider(pool)
                            : new io.github.cevin.jqueue.redis.RedisLuaQueueServiceProvider();
                });
        tryRegisterProvider(manager, "io.github.cevin.jqueue.redis.RedisStreamQueueServiceProvider",
                () -> {
                    io.github.cevin.jqueue.redis.RedisClientAdapter adapter =
                            context.getBean(io.github.cevin.jqueue.redis.RedisClientAdapter.class);

                    if (adapter != null) {
                        return new io.github.cevin.jqueue.redis.RedisStreamQueueServiceProvider(adapter);
                    }

                    redis.clients.jedis.JedisPool pool = context.getBean(redis.clients.jedis.JedisPool.class);
                    return pool != null
                            ? new io.github.cevin.jqueue.redis.RedisStreamQueueServiceProvider(pool)
                            : new io.github.cevin.jqueue.redis.RedisStreamQueueServiceProvider();
                });
        tryRegisterProvider(manager, "io.github.cevin.jqueue.rabbitmq.RabbitMqQueueServiceProvider",
                () -> {
                    com.rabbitmq.client.Connection conn = context.getBean(com.rabbitmq.client.Connection.class);
                    return new io.github.cevin.jqueue.rabbitmq.RabbitMqQueueServiceProvider(
                            conn, conn == null ? context.getBean(com.rabbitmq.client.ConnectionFactory.class) : null);
                });
        tryRegisterProvider(manager, "io.github.cevin.jqueue.rocketmq.RocketMqQueueServiceProvider",
                () -> {
                    org.apache.rocketmq.client.producer.DefaultMQProducer producer =
                            context.getBean(org.apache.rocketmq.client.producer.DefaultMQProducer.class);
                    org.apache.rocketmq.client.consumer.DefaultLitePullConsumer consumer =
                            context.getBean(org.apache.rocketmq.client.consumer.DefaultLitePullConsumer.class);
                    return new io.github.cevin.jqueue.rocketmq.RocketMqQueueServiceProvider(producer, consumer);
                });
        tryRegisterProvider(manager, "io.github.cevin.jqueue.sqs.SqsQueueServiceProvider",
                () -> {
                    io.github.cevin.jqueue.sqs.SqsOperations ops =
                            context.getBean(io.github.cevin.jqueue.sqs.SqsOperations.class);

                    if (ops != null) {
                        return new io.github.cevin.jqueue.sqs.SqsQueueServiceProvider(ops);
                    }

                    try {

                        Class<?> sqsClientClass = Class.forName("software.amazon.awssdk.services.sqs.SqsClient");
                        Object client = context.getBean(sqsClientClass);

                        if (client != null) {
                            Class<?> adapterClass = Class.forName("io.github.cevin.jqueue.sqs.AwsSdkSqsAdapter");
                            io.github.cevin.jqueue.sqs.SqsOperations adapted = (io.github.cevin.jqueue.sqs.SqsOperations)
                                    adapterClass.getDeclaredConstructor(sqsClientClass, boolean.class).newInstance(client, false);
                            return new io.github.cevin.jqueue.sqs.SqsQueueServiceProvider(adapted);
                        }

                    } catch (Throwable ex) {
                        log.warn("Failed to initialize AwsSdkSqsAdapter from SqsClient bean, falling back to SimpleSqsHttpClient: {}",
                                ex.getMessage(), ex);
                    }
                    return new io.github.cevin.jqueue.sqs.SqsQueueServiceProvider();
                });
        tryRegisterProvider(manager, "io.github.cevin.jqueue.cloudflare.CloudflareQueueServiceProvider",
                () -> {
                    io.github.cevin.jqueue.cloudflare.CloudflareQueueClient client =
                            context.getBean(io.github.cevin.jqueue.cloudflare.CloudflareQueueClient.class);
                    return new io.github.cevin.jqueue.cloudflare.CloudflareQueueServiceProvider(client);
                });
        tryRegisterProvider(manager, "io.github.cevin.jqueue.mns.AliyunMnsQueueServiceProvider",
                () -> {
                    io.github.cevin.jqueue.mns.AliyunMnsClient client =
                            context.getBean(io.github.cevin.jqueue.mns.AliyunMnsClient.class);
                    return new io.github.cevin.jqueue.mns.AliyunMnsQueueServiceProvider(client);
                });
        tryRegisterProvider(manager, "io.github.cevin.jqueue.kafka.KafkaQueueServiceProvider",
                () -> {
                    org.apache.kafka.clients.producer.KafkaProducer producer =
                            context.getBean(org.apache.kafka.clients.producer.KafkaProducer.class);
                    org.apache.kafka.clients.consumer.KafkaConsumer consumer =
                            context.getBean(org.apache.kafka.clients.consumer.KafkaConsumer.class);
                    DelayedJobStore delayedStore = context.getBean(DelayedJobStore.class);
                    return new io.github.cevin.jqueue.kafka.KafkaQueueServiceProvider(producer, consumer, delayedStore);
                });

    }

    private void tryRegisterProvider(QueueManager manager, String className, java.util.function.Supplier<QueueServiceProvider> factory) {

        try {

            Class.forName(className, false, getClass().getClassLoader());
            manager.registerProvider(factory.get());

        } catch (ClassNotFoundException ignored) {
        }

    }

    private void tryRegisterProviderByName(QueueManager manager, String className) {

        try {

            Class<?> clz = Class.forName(className);
            Object instance = clz.getDeclaredConstructor().newInstance();

            if (instance instanceof QueueServiceProvider provider) {
                manager.registerProvider(provider);
            }

        } catch (ClassNotFoundException ignored) {
        } catch (Exception e) {
            log.warn("Failed to auto-register optional provider {}: {}", className, e.getMessage());
        }

    }

    private void registerCustomDriversFromConfig(Props cfg, QueueManager manager) {

        Props driversProps = cfg.getProp("jqueue.drivers");

        if (driversProps == null || driversProps.isEmpty()) {
            return;
        }

        for (Map.Entry<Object, Object> entry : driversProps.entrySet()) {
            String driverName = String.valueOf(entry.getKey());
            String className = String.valueOf(entry.getValue());
            manager.registerDriverClass(driverName, className);
        }

    }

    private static LockOptions lockOptions(Props props) {

        String ttl = props.get("ttl-seconds", props.get("ttlSeconds"));
        return new LockOptions(props.get("store"), props.get("name"), ttl == null ? null : Long.valueOf(ttl));

    }

    private void configureLocks(Props cfg, QueueManager manager) {

        Props lock = cfg.getProp("jqueue.lock");
        manager.locks().defaults(lockOptions(lock));
        Props stores = lock.getProp("stores");

        stores.stringPropertyNames().stream().filter(key -> key.contains("."))
                .map(key -> key.substring(0, key.indexOf('.'))).distinct().forEach(name -> {
                    Props store = stores.getProp(name);
                    manager.locks().register(name, new LockStore(store.get("driver"), store.get("connection"),
                            store.get("prefix"), store.get("table"), store.get("class-name", store.get("className"))));
                });

        for (String name : manager.getConnectionNames()) {
            Props connection = cfg.getProp("jqueue.connections." + name);
            manager.locks().configure(name, null, lockOptions(connection.getProp("lock")));
            Props queues = connection.getProp("queues");

            queues.stringPropertyNames().stream().filter(key -> key.contains(".lock."))
                    .map(key -> key.substring(0, key.indexOf(".lock."))).distinct()
                    .forEach(queue -> manager.locks().configure(name, queue, lockOptions(queues.getProp(queue + ".lock"))));
        }

    }

    private void registerConnectionsFromConfig(Props cfg, QueueManager manager) {

        Props connections = cfg.getProp("jqueue.connections");

        if (connections == null || connections.isEmpty()) {
            return;
        }

        Map<String, Props> grouped = new LinkedHashMap<>();

        for (String key : connections.stringPropertyNames()) {
            int dot = key.indexOf('.');

            if (dot <= 0) {
                continue;
            }

            String connName = key.substring(0, dot);
            grouped.computeIfAbsent(connName, name -> connections.getProp(name));
        }

        for (Map.Entry<String, Props> entry : grouped.entrySet()) {
            String name = entry.getKey();
            Props p = entry.getValue();
            String driver = p.get("driver", name);
            String defaultQueue = p.get("default-queue", p.get("defaultQueue", "default"));
            long retryAfter = p.getLong("retry-after-seconds", p.getLong("retryAfterSeconds", 90L));
            Props optionsProps = p.getProp("options");
            Map<String, Object> options = new LinkedHashMap<>();

            if (optionsProps != null) {
                optionsProps.forEach((k, v) -> options.put(String.valueOf(k), v));
            }

            manager.addConnectionConfig(QueueConnectionConfig.builder(name, driver)
                    .defaultQueue(defaultQueue)
                    .retryAfter(Duration.ofSeconds(retryAfter))
                    .options(options)
                    .build());
        }

    }

    @Override
    public void stop() {

        if (queueManager != null) {
            log.info("JQueue Solon plugin shutting down gracefully...");
            queueManager.gracefulShutdown();
            workers.clear();
            registeredTargets.clear();
        }

    }
}
