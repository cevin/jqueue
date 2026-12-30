package io.github.cevin.jqueue.core.spi;

import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;

/**
 * Factory adapter that creates a {@link Queue} instance from a {@link QueueConnectionConfig}.
 * Mirrors Laravel's Illuminate\Queue\Connectors\ConnectorInterface.
 */
@FunctionalInterface
public interface QueueConnector {

    Queue connect(QueueConnectionConfig config);

    /** Creates a connection-specific store when the application has no instance of the requested type. */
    default <T> T createAdapter(QueueConnectionConfig config, Class<T> type) throws ReflectiveOperationException {

        var constructor = type.getDeclaredConstructor();
        constructor.setAccessible(true);
        return constructor.newInstance();

    }

    /**
     * Lightweight static validation hook called before opening live connections
     * (for example during application startup). Implementations should validate
     * option types and class names without performing network I/O.
     */
    default void validateConfig(QueueConnectionConfig config) {
    }
}
