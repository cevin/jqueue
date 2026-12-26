package io.github.cevin.jqueue.core;

/**
 * Factory interface allowing users to replace the default {@link QueueWorker}
 * with a custom subclass via {@link QueueManager#setWorkerFactory(WorkerFactory)}.
 */
@FunctionalInterface
public interface WorkerFactory {

    QueueWorker create(QueueManager manager, String connectionName, String queueName, WorkerOptions options);
}
