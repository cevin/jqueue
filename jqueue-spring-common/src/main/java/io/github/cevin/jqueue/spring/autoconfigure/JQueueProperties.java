package io.github.cevin.jqueue.spring.autoconfigure;

import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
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
        private int maxTries = 3;
        private long backoffSeconds = 0L;
        private boolean exponentialBackoff = false;
        private long shutdownTimeoutSeconds = 10L;

        public WorkerOptions toWorkerOptions() {

            return WorkerOptions.builder()
                    .concurrency(concurrency)
                    .sleep(Duration.ofMillis(sleepMillis))
                    .maxTries(maxTries)
                    .backoff(Duration.ofSeconds(backoffSeconds))
                    .exponentialBackoff(exponentialBackoff)
                    .shutdownTimeout(Duration.ofSeconds(shutdownTimeoutSeconds))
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
    }

    public static class ConnectionProperties {
        private String driver;
        private String defaultQueue = "default";
        private long retryAfterSeconds = 90L;
        private Map<String, Object> options = new LinkedHashMap<>();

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
    }
}
