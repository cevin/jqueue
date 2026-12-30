package io.github.cevin.jqueue.spring.autoconfigure;

import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.lock.LockOptions;
import io.github.cevin.jqueue.core.lock.LockRegistry;
import io.github.cevin.jqueue.core.lock.LockStore;
import io.github.cevin.jqueue.core.worker.WorkerOptions;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Configuration properties bound under {@code jqueue.*}.
 */
@ConfigurationProperties(prefix = "jqueue")
public class JQueueProperties {

    private boolean enabled = true;
    private String defaultConnection = "sync";
    private boolean autoStartWorkers = true;
    private String httpTransport;
    private String lockProvider;
    private LockProperties lock;
    private WorkerProperties worker = new WorkerProperties();
    private Map<String, String> drivers = new LinkedHashMap<>();
    private Map<String, ConnectionProperties> connections = new LinkedHashMap<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getDefaultConnection() {
        return defaultConnection;
    }

    public void setDefaultConnection(String defaultConnection) {
        this.defaultConnection = defaultConnection;
    }

    public boolean isAutoStartWorkers() {
        return autoStartWorkers;
    }

    public void setAutoStartWorkers(boolean autoStartWorkers) {
        this.autoStartWorkers = autoStartWorkers;
    }

    public String getHttpTransport() {
        return httpTransport;
    }

    public void setHttpTransport(String httpTransport) {
        this.httpTransport = httpTransport;
    }

    public record LockProperties(String store, String name, Long ttlSeconds, Map<String, LockStore> stores) {
    }

    public LockProperties getLock() {
        return lock;
    }

    public void setLock(LockProperties lock) {
        this.lock = lock;
    }

    public void configureLocks(LockRegistry registry) {

        if (lock != null) {
            registry.defaults(new LockOptions(lock.store(), lock.name(), lock.ttlSeconds()));

            if (lock.stores() != null) {
                lock.stores().forEach(registry::register);
            }
        }

        connections.forEach((name, connection) -> {
            registry.configure(name, null, connection.getLock());
            connection.getQueues().forEach((queue, options) -> registry.configure(name, queue, options.getLock()));
        });

    }

    public String getLockProvider() {
        return lockProvider;
    }

    public void setLockProvider(String lockProvider) {
        this.lockProvider = lockProvider;
    }

    public WorkerProperties getWorker() {
        return worker;
    }

    public void setWorker(WorkerProperties worker) {
        this.worker = worker;
    }

    public Map<String, String> getDrivers() {
        return drivers;
    }

    public void setDrivers(Map<String, String> drivers) {
        this.drivers = drivers;
    }

    public Map<String, ConnectionProperties> getConnections() {
        return connections;
    }

    public void setConnections(Map<String, ConnectionProperties> connections) {
        this.connections = connections;
    }

    public static class WorkerProperties {
        private int concurrency = 1;
        private long sleepMillis = 200L;
        private int maxTries = 1;
        private long backoffSeconds = 0L;
        private boolean exponentialBackoff = false;
        private long shutdownTimeoutSeconds = 10L;
        private boolean virtualThreads = false;

        public WorkerOptions toWorkerOptions() {

            return WorkerOptions.builder()
                    .concurrency(concurrency)
                    .sleep(Duration.ofMillis(sleepMillis))
                    .maxTries(maxTries)
                    .backoff(Duration.ofSeconds(backoffSeconds))
                    .exponentialBackoff(exponentialBackoff)
                    .shutdownTimeout(Duration.ofSeconds(shutdownTimeoutSeconds))
                    .virtualThreads(virtualThreads)
                    .build();

        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        public long getSleepMillis() {
            return sleepMillis;
        }

        public void setSleepMillis(long sleepMillis) {
            this.sleepMillis = sleepMillis;
        }

        public int getMaxTries() {
            return maxTries;
        }

        public void setMaxTries(int maxTries) {
            this.maxTries = maxTries;
        }

        public long getBackoffSeconds() {
            return backoffSeconds;
        }

        public void setBackoffSeconds(long backoffSeconds) {
            this.backoffSeconds = backoffSeconds;
        }

        public boolean isExponentialBackoff() {
            return exponentialBackoff;
        }

        public void setExponentialBackoff(boolean exponentialBackoff) {
            this.exponentialBackoff = exponentialBackoff;
        }

        public long getShutdownTimeoutSeconds() {
            return shutdownTimeoutSeconds;
        }

        public void setShutdownTimeoutSeconds(long shutdownTimeoutSeconds) {
            this.shutdownTimeoutSeconds = shutdownTimeoutSeconds;
        }

        public boolean isVirtualThreads() {
            return virtualThreads;
        }

        public void setVirtualThreads(boolean virtualThreads) {
            this.virtualThreads = virtualThreads;
        }
    }

    public WorkerOptions resolveWorkerOptions(String connectionName,
                                              String queueName,
                                              Integer explicitConcurrency,
                                              Long explicitSleepMillis,
                                              Integer explicitMaxTries,
                                              Duration explicitBackoff) {

        return resolveWorkerOptions(
                connectionName, queueName, explicitConcurrency, explicitSleepMillis,
                explicitMaxTries, explicitBackoff, null
        );

    }

    public WorkerOptions resolveWorkerOptions(String connectionName,
                                              String queueName,
                                              Integer explicitConcurrency,
                                              Long explicitSleepMillis,
                                              Integer explicitMaxTries,
                                              Duration explicitBackoff,
                                              Boolean explicitVirtualThreads) {

        String resolvedConnection = (connectionName == null || connectionName.isBlank())
                ? defaultConnection : connectionName;
        String resolvedQueue = (queueName == null || queueName.isBlank()) ? "default" : queueName;

        ConnectionProperties connProps = connections.get(resolvedConnection);
        WorkerOverrides connOverrides = connProps != null ? connProps.getWorker() : null;
        WorkerOverrides queueOverrides = (connProps != null && connProps.getQueues() != null)
                ? connProps.getQueues().get(resolvedQueue) : null;

        int concurrency = (explicitConcurrency != null && explicitConcurrency > 0)
                ? explicitConcurrency
                : firstPositive(
                        queueOverrides != null ? queueOverrides.getConcurrency() : null,
                        connOverrides != null ? connOverrides.getConcurrency() : null,
                        worker.getConcurrency()
                );
        long sleepMillis = (explicitSleepMillis != null && explicitSleepMillis >= 0L)
                ? explicitSleepMillis
                : firstNonNegative(
                        queueOverrides != null ? queueOverrides.getSleepMillis() : null,
                        connOverrides != null ? connOverrides.getSleepMillis() : null,
                        worker.getSleepMillis()
                );
        int maxTries = (explicitMaxTries != null && explicitMaxTries > 0)
                ? explicitMaxTries
                : firstPositive(
                        queueOverrides != null ? queueOverrides.getMaxTries() : null,
                        connOverrides != null ? connOverrides.getMaxTries() : null,
                        worker.getMaxTries()
                );
        Duration backoff = (explicitBackoff != null && !explicitBackoff.isZero())
                ? explicitBackoff
                : Duration.ofSeconds(firstNonNegative(
                        queueOverrides != null ? queueOverrides.getBackoffSeconds() : null,
                        connOverrides != null ? connOverrides.getBackoffSeconds() : null,
                        worker.getBackoffSeconds()
                ));
        boolean exponentialBackoff = firstNonNull(
                queueOverrides != null ? queueOverrides.getExponentialBackoff() : null,
                connOverrides != null ? connOverrides.getExponentialBackoff() : null,
                worker.isExponentialBackoff()
        );
        long shutdownTimeoutSeconds = firstPositiveLong(
                queueOverrides != null ? queueOverrides.getShutdownTimeoutSeconds() : null,
                connOverrides != null ? connOverrides.getShutdownTimeoutSeconds() : null,
                worker.getShutdownTimeoutSeconds()
        );
        boolean virtualThreads = explicitVirtualThreads != null
                ? explicitVirtualThreads
                : firstNonNull(
                        queueOverrides != null ? queueOverrides.getVirtualThreads() : null,
                        connOverrides != null ? connOverrides.getVirtualThreads() : null,
                        worker.isVirtualThreads()
                );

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

    private static int firstPositive(Integer first, Integer second, int fallback) {

        if (first != null && first > 0) {
            return first;
        }

        if (second != null && second > 0) {
            return second;
        }

        return fallback;

    }

    private static long firstNonNegative(Long first, Long second, long fallback) {

        if (first != null && first >= 0L) {
            return first;
        }

        if (second != null && second >= 0L) {
            return second;
        }

        return fallback;

    }

    private static long firstPositiveLong(Long first, Long second, long fallback) {

        if (first != null && first > 0L) {
            return first;
        }

        if (second != null && second > 0L) {
            return second;
        }

        return fallback;

    }

    private static boolean firstNonNull(Boolean first, Boolean second, boolean fallback) {

        if (first != null) {
            return first;
        }

        if (second != null) {
            return second;
        }

        return fallback;

    }

    public static class WorkerOverrides {
        private Integer concurrency;
        private Long sleepMillis;
        private Integer maxTries;
        private Long backoffSeconds;
        private Boolean exponentialBackoff;
        private Long shutdownTimeoutSeconds;
        private Boolean virtualThreads;
        private Boolean autoStart;
        private LockOptions lock;

        public LockOptions getLock() {
            return lock;
        }

        public void setLock(LockOptions lock) {
            this.lock = lock;
        }

        public Integer getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(Integer concurrency) {
            this.concurrency = concurrency;
        }

        public Long getSleepMillis() {
            return sleepMillis;
        }

        public void setSleepMillis(Long sleepMillis) {
            this.sleepMillis = sleepMillis;
        }

        public Integer getMaxTries() {
            return maxTries;
        }

        public void setMaxTries(Integer maxTries) {
            this.maxTries = maxTries;
        }

        public Long getBackoffSeconds() {
            return backoffSeconds;
        }

        public void setBackoffSeconds(Long backoffSeconds) {
            this.backoffSeconds = backoffSeconds;
        }

        public Boolean getExponentialBackoff() {
            return exponentialBackoff;
        }

        public void setExponentialBackoff(Boolean exponentialBackoff) {
            this.exponentialBackoff = exponentialBackoff;
        }

        public Long getShutdownTimeoutSeconds() {
            return shutdownTimeoutSeconds;
        }

        public void setShutdownTimeoutSeconds(Long shutdownTimeoutSeconds) {
            this.shutdownTimeoutSeconds = shutdownTimeoutSeconds;
        }

        public Boolean getVirtualThreads() {
            return virtualThreads;
        }

        public void setVirtualThreads(Boolean virtualThreads) {
            this.virtualThreads = virtualThreads;
        }

        public Boolean getAutoStart() {
            return autoStart;
        }

        public void setAutoStart(Boolean autoStart) {
            this.autoStart = autoStart;
        }
    }

    public static class ConnectionProperties {
        private String driver;
        private String defaultQueue = "default";
        private long retryAfterSeconds = 90L;
        private Map<String, Object> options = new LinkedHashMap<>();
        private WorkerOverrides worker = new WorkerOverrides();
        private Map<String, WorkerOverrides> queues = new LinkedHashMap<>();
        private LockOptions lock;

        public LockOptions getLock() {
            return lock;
        }

        public void setLock(LockOptions lock) {
            this.lock = lock;
        }

        public QueueConnectionConfig toConfig(String name) {

            return QueueConnectionConfig.builder(name, driver != null ? driver : name)
                    .defaultQueue(defaultQueue)
                    .retryAfter(Duration.ofSeconds(retryAfterSeconds))
                    .options(options)
                    .build();

        }

        public String getDriver() {
            return driver;
        }

        public void setDriver(String driver) {
            this.driver = driver;
        }

        public String getDefaultQueue() {
            return defaultQueue;
        }

        public void setDefaultQueue(String defaultQueue) {
            this.defaultQueue = defaultQueue;
        }

        public long getRetryAfterSeconds() {
            return retryAfterSeconds;
        }

        public void setRetryAfterSeconds(long retryAfterSeconds) {
            this.retryAfterSeconds = retryAfterSeconds;
        }

        public Map<String, Object> getOptions() {
            return options;
        }

        public void setOptions(Map<String, Object> options) {
            this.options = options;
        }

        public WorkerOverrides getWorker() {
            return worker;
        }

        public void setWorker(WorkerOverrides worker) {
            this.worker = worker;
        }

        public Map<String, WorkerOverrides> getQueues() {
            return queues;
        }

        public void setQueues(Map<String, WorkerOverrides> queues) {
            this.queues = queues;
        }
    }
}
