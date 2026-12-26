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
}
