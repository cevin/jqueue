package io.github.cevin.jqueue.core;

import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.NamedQueueConnector;
import io.github.cevin.jqueue.core.spi.QueueConnector;

import io.github.cevin.jqueue.core.admin.DefaultQueueAdmin;
import io.github.cevin.jqueue.core.admin.QueueAdmin;
import io.github.cevin.jqueue.core.consumer.ConsumerRegistry;
import io.github.cevin.jqueue.core.consumer.JQueueJob;
import io.github.cevin.jqueue.core.delay.DelayedJobStore;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.event.QueueLogEvent;
import io.github.cevin.jqueue.core.failed.FailedJobProvider;
import io.github.cevin.jqueue.core.failed.InMemoryFailedJobProvider;
import io.github.cevin.jqueue.core.flow.InMemoryJobBatchRepository;
import io.github.cevin.jqueue.core.flow.JobBatchDispatcher;
import io.github.cevin.jqueue.core.flow.JobBatchRepository;
import io.github.cevin.jqueue.core.flow.JobChain;
import io.github.cevin.jqueue.core.http.HttpTransport;
import io.github.cevin.jqueue.core.http.JdkHttpTransport;
import io.github.cevin.jqueue.core.lock.LockRegistry;
import io.github.cevin.jqueue.core.lock.JobLockProvider;
import io.github.cevin.jqueue.core.serialization.JacksonJobSerializer;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import io.github.cevin.jqueue.core.tx.DispatchTransactionSupport;
import io.github.cevin.jqueue.core.worker.QueueWorker;
import io.github.cevin.jqueue.core.worker.WorkerExecutorFactory;
import io.github.cevin.jqueue.core.worker.WorkerFactory;
import io.github.cevin.jqueue.core.worker.WorkerListener;
import io.github.cevin.jqueue.core.worker.WorkerOptions;

import io.github.cevin.jqueue.memory.MemoryConnector;
import io.github.cevin.jqueue.sync.SyncConnector;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Central manager and registry mirroring Laravel's Illuminate\Queue\QueueManager.
 * Supports driver extension ({@link #addConnector(String, QueueConnector)}),
 * service providers ({@link #registerProvider(QueueServiceProvider)}),
 * and replacing core services (serializer, registry, failed job provider, worker factory).
 */
public class QueueManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(QueueManager.class);

    // Driver connectors, connection configs & live queue instances
    private final Map<String, QueueConnector> connectors = new ConcurrentHashMap<>();
    private final Map<String, QueueConnectionConfig> configs = new ConcurrentHashMap<>();
    private final Map<String, Queue> connections = new ConcurrentHashMap<>();
    private final Map<String, FailedJobProvider> connectionFailureStores = new ConcurrentHashMap<>();
    private final Map<String, JobLockProvider> connectionLockProviders = new ConcurrentHashMap<>();

    // Listeners, interceptors, workers & service providers
    private final List<WorkerListener> workerListeners = new CopyOnWriteArrayList<>();
    private final List<QueueInterceptor> interceptors = new CopyOnWriteArrayList<>();
    private final List<QueueWorker> managedWorkers = new CopyOnWriteArrayList<>();
    private final List<QueueServiceProvider> providers = new CopyOnWriteArrayList<>();
    private final AtomicBoolean shutdownHookRegistered = new AtomicBoolean(false);
    private Thread shutdownHookThread;

    // Routing & tracing defaults
    private String defaultConnection = "sync";
    private String traceIdKey = "traceId";

    // Pluggable core services
    private JobSerializer serializer;
    private ConsumerRegistry consumerRegistry;
    private FailedJobProvider failedJobProvider;
    private JobLockProvider jobLockProvider;
    private final LockRegistry locks = new LockRegistry(this);
    private DelayedJobStore delayedJobStore;
    private JobBatchRepository batchRepository;
    private DispatchTransactionSupport transactionSupport;
    private HttpTransport httpTransport;

    // Container / DI integration callbacks (Spring, Solon, etc.)
    private java.util.function.Consumer<JQueueJob> jobInitializer;
    private java.util.function.Function<Class<?>, Object> beanResolver;

    // Worker construction & executor pool strategies
    private WorkerFactory workerFactory;
    private WorkerExecutorFactory workerExecutorFactory;
    private boolean booted;

    public QueueManager() {
        this(new JacksonJobSerializer());
    }

    public QueueManager(JobSerializer serializer) {

        this.serializer = Objects.requireNonNull(serializer, "serializer must not be null");
        this.consumerRegistry = new ConsumerRegistry(this.serializer);
        this.failedJobProvider = new InMemoryFailedJobProvider();
        this.batchRepository = new InMemoryJobBatchRepository();
        this.transactionSupport = DispatchTransactionSupport.immediate();
        this.httpTransport = new JdkHttpTransport();
        this.workerFactory = QueueWorker::new;
        this.workerExecutorFactory = WorkerExecutorFactory.defaultPool();
        registerDefaultConnectors();
        registerDefaultConnections();

    }

    protected void registerDefaultConnectors() {

        addConnector("sync", new SyncConnector(this));
        addConnector("memory", new MemoryConnector(this));

    }

    protected void registerDefaultConnections() {

        addConnectionConfig(QueueConnectionConfig.builder("sync", "sync").build());
        addConnectionConfig(QueueConnectionConfig.builder("memory", "memory").build());

    }

    public QueueManager registerProvider(QueueServiceProvider provider) {

        Objects.requireNonNull(provider, "provider must not be null");
        providers.add(provider);

        if (booted) {
            provider.register(this);
            provider.boot(this);
        }

        return this;

    }

    public QueueManager boot() {

        if (booted) {
            return this;
        }

        loadServiceProviders();
        List<QueueServiceProvider> ordered = new ArrayList<>(providers);
        ordered.sort(Comparator.comparingInt(QueueServiceProvider::order));

        for (QueueServiceProvider provider : ordered) {
            provider.register(this);
        }

        for (QueueServiceProvider provider : ordered) {
            provider.boot(this);
        }

        booted = true;
        return this;

    }

    /**
     * Discovers {@link QueueServiceProvider} implementations registered via standard Java SPI
     * ({@code META-INF/services/io.github.cevin.jqueue.core.QueueServiceProvider}).
     */
    protected void loadServiceProviders() {

        ServiceLoader<QueueServiceProvider> loader = ServiceLoader.load(QueueServiceProvider.class);

        for (QueueServiceProvider discovered : loader) {
            boolean alreadyRegistered = providers.stream()
                    .anyMatch(p -> discovered.getClass().isAssignableFrom(p.getClass()));

            if (!alreadyRegistered) {
                providers.add(discovered);
            }
        }

    }

    /**
     * Registers a custom driver connector or provider dynamically by fully qualified class name.
     * Supports:
     * <ul>
     *     <li>{@link QueueConnector} with {@code (QueueManager)} or no-arg constructor</li>
     *     <li>{@link QueueServiceProvider} with no-arg constructor</li>
     * </ul>
     */
    public QueueManager registerDriverClass(String driverName, String className) {

        Objects.requireNonNull(driverName, "driverName must not be null");
        Objects.requireNonNull(className, "className must not be null");

        try {

            Class<?> clazz = Class.forName(className);

            if (QueueConnector.class.isAssignableFrom(clazz)) {
                QueueConnector connector = instantiateConnector(clazz);
                return addConnector(driverName, connector);
            }

            if (QueueServiceProvider.class.isAssignableFrom(clazz)) {
                Constructor<?> ctor = clazz.getDeclaredConstructor();
                ctor.setAccessible(true);
                QueueServiceProvider provider = (QueueServiceProvider) ctor.newInstance();
                return registerProvider(provider);
            }

            throw new QueueException("Driver class " + className
                    + " must implement QueueConnector or QueueServiceProvider");

        } catch (QueueException e) {
            throw e;
        } catch (Exception e) {
            throw new QueueException("Failed to instantiate custom driver '" + driverName + "' from class: " + className, e);
        }

    }

    private QueueConnector instantiateConnector(Class<?> clazz) throws Exception {

        try {

            Constructor<?> ctor = clazz.getDeclaredConstructor(QueueManager.class);
            ctor.setAccessible(true);
            return (QueueConnector) ctor.newInstance(this);

        } catch (NoSuchMethodException ignored) {
            Constructor<?> ctor = clazz.getDeclaredConstructor();
            ctor.setAccessible(true);
            return (QueueConnector) ctor.newInstance();
        }

    }

    public QueueManager addConnector(NamedQueueConnector connector) {

        Objects.requireNonNull(connector, "connector must not be null");
        return addConnector(connector.driverName(), connector);

    }

    public QueueManager addConnector(String driver, QueueConnector connector) {

        Objects.requireNonNull(driver, "driver must not be null");
        Objects.requireNonNull(connector, "connector must not be null");
        connectors.put(driver.toLowerCase(), connector);
        return this;

    }

    /**
     * Laravel-style alias for {@link #addConnector(String, QueueConnector)}.
     */
    public QueueManager extend(String driver, QueueConnector connector) {
        return addConnector(driver, connector);
    }

    public boolean hasConnector(String driver) {
        return driver != null && connectors.containsKey(driver.toLowerCase());
    }

    public QueueConnector getConnector(String driver) {

        QueueConnector connector = connectors.get(driver.toLowerCase());

        if (connector == null) {
            throw new QueueException("No connector registered for driver: " + driver);
        }

        return connector;

    }

    public QueueManager addConnectionConfig(QueueConnectionConfig config) {

        Objects.requireNonNull(config, "config must not be null");
        configs.put(config.getName(), config);
        connectionLockProviders.remove(config.getName());
        locks.invalidate(config.getName());
        connectionFailureStores.remove(config.getName());
        // Clear cached instance so updated config takes effect cleanly
        Queue removed = connections.remove(config.getName());

        if (removed != null) {
            removed.close();
        }

        return this;

    }

    public QueueConnectionConfig getConnectionConfig(String name) {
        return configs.get(name);
    }

    /**
     * Performs lightweight static validation on the default connection and all registered
     * connection configurations without opening live broker or database connections.
     */
    public QueueManager validateConfigurations() {

        if (defaultConnection != null && !defaultConnection.isBlank()
                && !configs.containsKey(defaultConnection) && !hasConnector(defaultConnection)) {
            throw new QueueException("Default queue connection not configured: " + defaultConnection);
        }

        for (QueueConnectionConfig config : configs.values()) {
            QueueConnector connector = getConnector(config.getDriver());
            validateLockProviderConfig(config);
            validateAdapter(config, "failedJobProvider", FailedJobProvider.class);
            connector.validateConfig(config);
        }

        return this;

    }

    protected void validateLockProviderConfig(QueueConnectionConfig config) {

        Object rawProvider = config.getOption("lockProvider");

        if (rawProvider != null && !(rawProvider instanceof JobLockProvider)) {
            throw new QueueException(
                    "Option 'lockProvider' on connection '" + config.getName()
                            + "' must implement JobLockProvider, got: " + rawProvider.getClass().getName()
            );
        }

        String className = config.getString("lockProviderClass", null);

        if (className != null && !className.isBlank()) {
            validateJobLockProviderClass(config.getName(), className);
        }

    }

    protected void validateJobLockProviderClass(String connectionName, String className) {

        try {

            Class<?> clazz = Class.forName(className);

            if (!JobLockProvider.class.isAssignableFrom(clazz)) {
                throw new QueueException(
                        "Option 'lockProviderClass' on connection '" + connectionName
                                + "' must implement JobLockProvider: " + className
                );
            }

            if (clazz.isInterface() || Modifier.isAbstract(clazz.getModifiers())) {
                throw new QueueException(
                        "Option 'lockProviderClass' on connection '" + connectionName
                                + "' must be a concrete class: " + className
                );
            }

        } catch (ClassNotFoundException e) {
            throw new QueueException("JobLockProvider class not found: " + className, e);
        }

    }

    public Set<String> getConnectionNames() {
        return Collections.unmodifiableSet(configs.keySet());
    }

    public String getDefaultConnection() {
        return defaultConnection;
    }

    public QueueManager setDefaultConnection(String defaultConnection) {

        this.defaultConnection = Objects.requireNonNull(defaultConnection, "defaultConnection must not be null");
        return this;

    }

    public String getTraceIdKey() {
        return traceIdKey;
    }

    public QueueManager setTraceIdKey(String traceIdKey) {

        this.traceIdKey = (traceIdKey == null || traceIdKey.isBlank()) ? "traceId" : traceIdKey;
        return this;

    }

    public Queue connection() {
        return connection(defaultConnection);
    }

    public Queue connection(String name) {

        String targetName = (name == null || name.isBlank()) ? defaultConnection : name;
        return connections.computeIfAbsent(targetName, this::resolveConnection);

    }

    protected Queue resolveConnection(String name) {

        QueueConnectionConfig config = configs.get(name);

        if (config == null) {
            // If a connector exists with the same name as the connection, auto-create default config
            if (hasConnector(name)) {
                config = QueueConnectionConfig.builder(name, name).build();
            } else {
                throw new QueueException("Queue connection not configured: " + name);
            }
        }

        QueueConnector connector = getConnector(config.getDriver());
        return connector.connect(config);

    }

    public JobSerializer getSerializer() {
        return serializer;
    }

    public QueueManager setSerializer(JobSerializer serializer) {

        this.serializer = Objects.requireNonNull(serializer, "serializer must not be null");
        this.consumerRegistry.setSerializer(this.serializer);
        return this;

    }

    public ConsumerRegistry getConsumerRegistry() {
        return consumerRegistry;
    }

    public QueueManager setConsumerRegistry(ConsumerRegistry consumerRegistry) {

        this.consumerRegistry = Objects.requireNonNull(consumerRegistry, "consumerRegistry must not be null");

        if (this.jobInitializer != null) {
            this.consumerRegistry.setJobInitializer(this.jobInitializer);
        }

        return this;

    }

    public FailedJobProvider resolveFailedJobProvider(String connectionName) {

        QueueConnectionConfig config = configs.get(connectionName);

        if (config == null || !config.hasOption("failedJobProvider", "failedJobProviderClass")) {
            return getFailedJobProvider();
        }

        return connectionFailureStores.computeIfAbsent(connectionName, key -> {
            validateAdapter(config, "failedJobProvider", FailedJobProvider.class);
            FailedJobProvider instance = config.getOption("failedJobProvider", FailedJobProvider.class);
            return instance != null ? instance : createAdapter(config,
                    config.getString("failedJobProviderClass", null), FailedJobProvider.class);
        });

    }

    public <T> void validateAdapter(QueueConnectionConfig config, String option, Class<T> contract) {

        Object value = config.getOption(option);

        if (value != null && !contract.isInstance(value)) {
            throw new QueueException(option + " must implement " + contract.getName());
        }

        if (config.hasOption(option + "Class")) {
            adapterType(config.getString(option + "Class", null), contract);
        }

    }

    private <T> Class<? extends T> adapterType(String name, Class<T> contract) {

        try {

            Class<? extends T> type = Class.forName(name, false, getClass().getClassLoader()).asSubclass(contract);

            if (Modifier.isAbstract(type.getModifiers())) {
                throw new QueueException("Adapter must be a concrete class: " + name);
            }

            return type;

        } catch (ClassNotFoundException | ClassCastException e) {
            throw new QueueException("Expected an implementation of " + contract.getName() + ": " + name, e);
        }

    }

    public <T> T createAdapter(QueueConnectionConfig config, String className, Class<T> contract) {

        Class<? extends T> type = adapterType(className, contract);
        T bean = resolveBean(type);

        if (bean != null) {
            return bean;
        }

        try {
            if (config == null) {
                var constructor = type.getDeclaredConstructor();
                constructor.setAccessible(true);
                return constructor.newInstance();
            }

            return getConnector(config.getDriver()).createAdapter(config, type);
        } catch (ReflectiveOperationException e) {
            throw new QueueException("Failed to construct adapter: " + className, e);
        }

    }

    public FailedJobProvider getFailedJobProvider() {
        return failedJobProvider;
    }

    public QueueManager setFailedJobProvider(FailedJobProvider failedJobProvider) {

        this.failedJobProvider = Objects.requireNonNull(failedJobProvider, "failedJobProvider must not be null");
        return this;

    }

    public LockRegistry locks() {
        return locks;
    }

    public JobLockProvider getJobLockProvider() {
        return jobLockProvider;
    }

    public QueueManager setJobLockProvider(JobLockProvider jobLockProvider) {

        this.jobLockProvider = jobLockProvider;
        return this;

    }

    public QueueManager registerJobLockProviderClass(String className) {

        Objects.requireNonNull(className, "className must not be null");
        return setJobLockProvider(instantiateJobLockProvider(className));

    }

    /**
     * Resolves the effective {@link JobLockProvider} for the given connection:
     * <ol>
     *     <li>Per-connection {@code options.lockProvider} instance</li>
     *     <li>Per-connection {@code options.lockProviderClass} class name</li>
     *     <li>Global {@link #getJobLockProvider()} configured on this manager</li>
     * </ol>
     * Returns {@code null} when neither connection-level nor global lock provider is configured.
     */
    public JobLockProvider resolveJobLockProvider(String connectionName) {

        String targetName = (connectionName == null || connectionName.isBlank()) ? defaultConnection : connectionName;
        QueueConnectionConfig config = configs.get(targetName);

        if (config != null) {
            Object rawProvider = config.getOption("lockProvider");

            if (rawProvider != null) {
                if (!(rawProvider instanceof JobLockProvider provider)) {
                    throw new QueueException(
                            "Option 'lockProvider' on connection '" + config.getName()
                                    + "' must implement JobLockProvider, got: " + rawProvider.getClass().getName()
                    );
                }

                return provider;
            }

            String className = config.getString("lockProviderClass", null);

            if (className != null && !className.isBlank()) {
                return connectionLockProviders.computeIfAbsent(
                        targetName, key -> createAdapter(config, className, JobLockProvider.class)
                );
            }
        }

        return jobLockProvider;

    }

    protected JobLockProvider instantiateJobLockProvider(String className) {

        try {

            Class<?> clazz = Class.forName(className);

            if (!JobLockProvider.class.isAssignableFrom(clazz)) {
                throw new QueueException("Class " + className + " must implement JobLockProvider");
            }

            if (clazz.isInterface() || Modifier.isAbstract(clazz.getModifiers())) {
                throw new QueueException("JobLockProvider class must be a concrete class: " + className);
            }

            Constructor<?> ctor = clazz.getDeclaredConstructor();
            ctor.setAccessible(true);
            return (JobLockProvider) ctor.newInstance();

        } catch (QueueException e) {
            throw e;
        } catch (Exception e) {
            throw new QueueException("Failed to instantiate JobLockProvider: " + className, e);
        }

    }

    public DelayedJobStore getDelayedJobStore() {
        return delayedJobStore;
    }

    public QueueManager setDelayedJobStore(DelayedJobStore delayedJobStore) {

        this.delayedJobStore = delayedJobStore;
        return this;

    }

    public JobBatchRepository getBatchRepository() {
        return batchRepository;
    }

    public QueueManager setBatchRepository(JobBatchRepository batchRepository) {

        this.batchRepository = Objects.requireNonNull(batchRepository, "batchRepository must not be null");
        return this;

    }

    public DispatchTransactionSupport getTransactionSupport() {
        return transactionSupport;
    }

    public QueueManager setTransactionSupport(DispatchTransactionSupport transactionSupport) {

        this.transactionSupport = Objects.requireNonNull(transactionSupport, "transactionSupport must not be null");
        return this;

    }

    public HttpTransport getHttpTransport() {
        return httpTransport;
    }

    public QueueManager setJobInitializer(java.util.function.Consumer<JQueueJob> jobInitializer) {

        this.jobInitializer = jobInitializer;
        this.consumerRegistry.setJobInitializer(jobInitializer);
        return this;

    }

    public java.util.function.Consumer<JQueueJob> getJobInitializer() {
        return jobInitializer;
    }

    public QueueManager setBeanResolver(java.util.function.Function<Class<?>, Object> beanResolver) {

        this.beanResolver = beanResolver;
        return this;

    }

    @SuppressWarnings("unchecked")
    public <T> T resolveBean(Class<T> type) {

        if (beanResolver == null || type == null) {
            return null;
        }

        return (T) beanResolver.apply(type);

    }

    public QueueManager setHttpTransport(HttpTransport httpTransport) {

        this.httpTransport = Objects.requireNonNull(httpTransport, "httpTransport must not be null");
        return this;

    }

    public QueueManager registerHttpTransportClass(String className) {

        Objects.requireNonNull(className, "className must not be null");

        try {

            Class<?> clazz = Class.forName(className);

            if (!HttpTransport.class.isAssignableFrom(clazz)) {
                throw new QueueException("Class " + className + " must implement HttpTransport");
            }

            Constructor<?> ctor = clazz.getDeclaredConstructor();
            ctor.setAccessible(true);
            return setHttpTransport((HttpTransport) ctor.newInstance());

        } catch (QueueException e) {
            throw e;
        } catch (Exception e) {
            throw new QueueException("Failed to instantiate HttpTransport: " + className, e);
        }

    }

    public QueueAdmin admin() {
        return new DefaultQueueAdmin(this);
    }

    public JobChain chain() {
        return JobChain.create(this);
    }

    public JobBatchDispatcher batch() {
        return JobBatchDispatcher.create(this);
    }

    public WorkerFactory getWorkerFactory() {
        return workerFactory;
    }

    public QueueManager setWorkerFactory(WorkerFactory workerFactory) {

        this.workerFactory = Objects.requireNonNull(workerFactory, "workerFactory must not be null");
        return this;

    }

    public WorkerExecutorFactory getWorkerExecutorFactory() {
        return workerExecutorFactory;
    }

    public QueueManager setWorkerExecutorFactory(WorkerExecutorFactory workerExecutorFactory) {

        this.workerExecutorFactory = Objects.requireNonNull(workerExecutorFactory, "workerExecutorFactory must not be null");
        return this;

    }

    public QueueManager addWorkerListener(WorkerListener listener) {

        Objects.requireNonNull(listener, "listener must not be null");
        workerListeners.add(listener);
        return this;

    }

    public List<WorkerListener> getWorkerListeners() {
        return Collections.unmodifiableList(workerListeners);
    }

    public QueueManager addInterceptor(QueueInterceptor interceptor) {

        Objects.requireNonNull(interceptor, "interceptor must not be null");
        interceptors.add(interceptor);
        return this;

    }

    public List<QueueInterceptor> getInterceptors() {
        return Collections.unmodifiableList(interceptors);
    }

    public QueueWorker createWorker(String connectionName, String queueName, WorkerOptions options) {

        QueueWorker worker = workerFactory.create(this, connectionName, queueName, options);
        managedWorkers.add(worker);
        return worker;

    }

    public List<QueueWorker> getManagedWorkers() {
        return Collections.unmodifiableList(managedWorkers);
    }

    /**
     * Registers a JVM shutdown hook that gracefully drains all managed workers and closes connections.
     */
    /**
     * Central log entry point routing internal framework log entries through
     * {@link QueueInterceptor#onLog(QueueLogEvent)} before writing to SLF4J.
     * Returning {@code false} from any interceptor suppresses SLF4J output while keeping
     * all retry/failure/shutdown execution intact.
     */
    public void emitLog(QueueLogEvent event) {

        boolean shouldLog = true;

        for (QueueInterceptor interceptor : new ArrayList<>(interceptors)) {
            try {
                if (!interceptor.onLog(event)) {
                    shouldLog = false;
                }

            } catch (Throwable hookEx) {
                log.error("Error in QueueInterceptor.onLog: {}", hookEx.getMessage(), hookEx);
            }
        }

        if (!shouldLog) {
            return;
        }

        boolean withStack = event.includeStackTrace() && event.error() != null;

        switch (event.level()) {
            case DEBUG -> {
                if (withStack) {
                    log.debug(event.message(), event.error());
                } else {
                    log.debug(event.message());
                }
            }
            case INFO -> {
                if (withStack) {
                    log.info(event.message(), event.error());
                } else {
                    log.info(event.message());
                }
            }
            case WARN -> {
                if (withStack) {
                    log.warn(event.message(), event.error());
                } else {
                    log.warn(event.message());
                }
            }
            case ERROR -> {
                if (withStack) {
                    log.error(event.message(), event.error());
                } else {
                    log.error(event.message());
                }
            }
        }

    }

    public QueueManager enableShutdownHook() {

        if (shutdownHookRegistered.compareAndSet(false, true)) {
            shutdownHookThread = new Thread(this::gracefulShutdown, "jqueue-shutdown-hook");
            Runtime.getRuntime().addShutdownHook(shutdownHookThread);
        }

        return this;

    }

    /**
     * Gracefully stops all managed workers (waiting for in-flight jobs to complete) and closes connections.
     */
    public void gracefulShutdown() {

        for (QueueWorker worker : managedWorkers) {
            try {
                worker.stop();
            } catch (Exception ex) {
                emitLog(QueueLogEvent.ofWorker(
                        QueueLogEvent.Level.WARN,
                        QueueLogEvent.Category.SHUTDOWN_ERROR,
                        worker.getConnectionName(),
                        worker.getQueueName(),
                        "Error while stopping worker during graceful shutdown: " + ex.getMessage(),
                        ex
                ));
            }
        }

        managedWorkers.clear();
        close();

    }

    public QueueDispatcher dispatcher() {
        return new QueueDispatcher(this);
    }

    @Override
    public void close() {

        for (Queue queue : connections.values()) {
            try {
                queue.close();
            } catch (Exception ex) {
                emitLog(QueueLogEvent.ofWorker(
                        QueueLogEvent.Level.WARN,
                        QueueLogEvent.Category.SHUTDOWN_ERROR,
                        queue.getConnectionName(),
                        queue.getDefaultQueue(),
                        "Error while closing queue connection '" + queue.getConnectionName() + "': " + ex.getMessage(),
                        ex
                ));
            }
        }

        connections.clear();

    }
}
