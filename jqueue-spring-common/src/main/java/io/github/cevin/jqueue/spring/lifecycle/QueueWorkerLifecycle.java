package io.github.cevin.jqueue.spring.lifecycle;

import io.github.cevin.jqueue.spring.autoconfigure.JQueueProperties;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.worker.QueueWorker;
import io.github.cevin.jqueue.core.worker.WorkerOptions;
import org.springframework.context.SmartLifecycle;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages background {@link QueueWorker} instances tied to the Spring Boot application lifecycle.
 */
public class QueueWorkerLifecycle implements SmartLifecycle {

    private final QueueManager queueManager;
    private final JQueueProperties properties;
    private final List<QueueWorker> workers = Collections.synchronizedList(new ArrayList<>());
    private final Set<String> registeredTargets = ConcurrentHashMap.newKeySet();
    private volatile boolean running;

    public QueueWorkerLifecycle(QueueManager queueManager, JQueueProperties properties) {

        this.queueManager = queueManager;
        this.properties = properties;

    }

    public void registerWorker(String connectionName, String queueName, WorkerOptions options) {

        String resolvedConnection = (connectionName == null || connectionName.isBlank())
                ? queueManager.getDefaultConnection() : connectionName;
        String resolvedQueue = (queueName == null || queueName.isBlank()) ? "default" : queueName;

        // Skip background polling workers for synchronous driver
        var config = queueManager.getConnectionConfig(resolvedConnection);
        String driver = config != null ? config.getDriver() : resolvedConnection;

        if ("sync".equalsIgnoreCase(driver)) {
            return;
        }

        String key = resolvedConnection + "::" + resolvedQueue;

        if (!registeredTargets.add(key)) {
            return;
        }

        QueueWorker worker = queueManager.createWorker(resolvedConnection, resolvedQueue, options);
        workers.add(worker);

        if (running && properties.isAutoStartWorkers()) {
            worker.start();
        }

    }

    public List<QueueWorker> getWorkers() {

        synchronized (workers) {
            return new ArrayList<>(workers);
        }

    }

    @Override
    public void start() {

        if (running) {
            return;
        }

        running = true;

        if (properties.isAutoStartWorkers()) {
            List<QueueWorker> snapshot;

            synchronized (workers) {
                snapshot = new ArrayList<>(workers);
            }

            for (QueueWorker worker : snapshot) {
                worker.start();
            }
        }

    }

    @Override
    public void stop() {

        running = false;
        List<QueueWorker> snapshot;

        synchronized (workers) {
            snapshot = new ArrayList<>(workers);
        }

        for (QueueWorker worker : snapshot) {
            worker.stop();
        }

    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 100;
    }
}
