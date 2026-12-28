package io.github.cevin.jqueue.core.worker;

import java.lang.reflect.Method;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Strategy for creating the {@link ExecutorService} backing a {@link QueueWorker}.
 * <p>
 * Defaults to a fixed daemon platform thread pool named
 * {@code jqueue-worker-<connection>-<queue>-<n>}. When {@link WorkerOptions#isVirtualThreads()}
 * is {@code true} on JDK 21+, the default factory automatically uses virtual threads and
 * transparently falls back to daemon platform threads on older JVMs.
 */
@FunctionalInterface
public interface WorkerExecutorFactory {

    /**
     * Creates (or supplies) an executor service for the given worker.
     */
    ExecutorService create(String connectionName, String queueName, int concurrency);

    /**
     * Creates (or supplies) an executor service honoring {@link WorkerOptions} (such as
     * {@link WorkerOptions#isVirtualThreads()}). Defaults to delegating to
     * {@link #create(String, String, int)} for backward compatibility.
     */
    default ExecutorService create(String connectionName, String queueName, WorkerOptions options) {

        int concurrency = options != null ? options.getConcurrency() : 1;
        return create(connectionName, queueName, concurrency);

    }

    /**
     * Whether {@link QueueWorker#stop()} should call {@code shutdown()} /
     * {@code awaitTermination(...)} on the returned executor. Override to return
     * {@code false} when reusing a shared application-wide executor pool.
     */
    default boolean isShutdownManaged() {
        return true;
    }

    /**
     * Returns {@code true} if the current JVM supports {@code Executors.newVirtualThreadPerTaskExecutor()}.
     */
    static boolean isVirtualThreadsSupported() {
        return VirtualThreadSupport.NEW_VIRTUAL_EXECUTOR != null;
    }

    /**
     * Creates a virtual-thread-per-task executor on JDK 21+, or {@code null} when unavailable.
     */
    static ExecutorService createVirtualThreadExecutorOrNull() {

        Method factory = VirtualThreadSupport.NEW_VIRTUAL_EXECUTOR;

        if (factory == null) {
            return null;
        }

        try {
            return (ExecutorService) factory.invoke(null);
        } catch (Throwable ex) {
            return null;
        }

    }

    /**
     * Returns a factory that uses virtual threads when supported by the JVM,
     * falling back to {@link #defaultPool()} daemon platform threads otherwise.
     */
    static WorkerExecutorFactory virtualThreadsOrDefault() {

        WorkerExecutorFactory fallback = defaultPool();
        return (connectionName, queueName, concurrency) -> {
            ExecutorService virtual = createVirtualThreadExecutorOrNull();
            return virtual != null ? virtual : fallback.create(connectionName, queueName, concurrency);
        };

    }

    /**
     * Default Java 17 compatible fixed daemon thread pool per worker.
     * Automatically switches to virtual threads when {@link WorkerOptions#isVirtualThreads()}
     * is {@code true} and the current JVM supports them.
     */
    static WorkerExecutorFactory defaultPool() {

        return new WorkerExecutorFactory() {
            @Override
            public ExecutorService create(String connectionName, String queueName, int concurrency) {

                int size = Math.max(1, concurrency);
                AtomicInteger threadIndex = new AtomicInteger(1);
                return Executors.newFixedThreadPool(size, r -> {
                    Thread t = new Thread(r, "jqueue-worker-" + connectionName + "-" + queueName + "-" + threadIndex.getAndIncrement());
                    t.setDaemon(true);
                    return t;
                });

            }

            @Override
            public ExecutorService create(String connectionName, String queueName, WorkerOptions options) {

                if (options != null && options.isVirtualThreads()) {
                    ExecutorService virtual = createVirtualThreadExecutorOrNull();

                    if (virtual != null) {
                        return virtual;
                    }
                }

                int concurrency = options != null ? options.getConcurrency() : 1;
                return create(connectionName, queueName, concurrency);

            }
        };

    }

    final class VirtualThreadSupport {
        static final Method NEW_VIRTUAL_EXECUTOR = findFactory();

        private VirtualThreadSupport() {
        }

        private static Method findFactory() {

            try {
                return Executors.class.getMethod("newVirtualThreadPerTaskExecutor");
            } catch (NoSuchMethodException | SecurityException ex) {
                return null;
            }

        }
    }
}
