package io.github.cevin.jqueue.core.worker;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Strategy for creating the {@link ExecutorService} backing a {@link QueueWorker}.
 * <p>
 * Defaults to a fixed daemon platform thread pool named
 * {@code jqueue-worker-<connection>-<queue>-<n>}. On JDK 21+, users can supply virtual
 * threads directly without changing worker code:
 * <pre>{@code
 * manager.setWorkerExecutorFactory(
 *     (conn, queue, concurrency) -> Executors.newVirtualThreadPerTaskExecutor()
 * );
 * }</pre>
 */
@FunctionalInterface
public interface WorkerExecutorFactory {

    /**
     * Creates (or supplies) an executor service for the given worker.
     */
    ExecutorService create(String connectionName, String queueName, int concurrency);

    /**
     * Whether {@link QueueWorker#stop()} should call {@code shutdown()} /
     * {@code awaitTermination(...)} on the returned executor. Override to return
     * {@code false} when reusing a shared application-wide executor pool.
     */
    default boolean isShutdownManaged() {

        return true;
    }

    /**
     * Default Java 17 compatible fixed daemon thread pool per worker.
     */
    static WorkerExecutorFactory defaultPool() {
        return (connectionName, queueName, concurrency) -> {
            int size = Math.max(1, concurrency);
            AtomicInteger threadIndex = new AtomicInteger(1);
            return Executors.newFixedThreadPool(size, r -> {
                Thread t = new Thread(r, "jqueue-worker-" + connectionName + "-" + queueName + "-" + threadIndex.getAndIncrement());
                t.setDaemon(true);
                return t;
            });
        };
    }
}
