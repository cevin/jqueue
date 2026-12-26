package io.github.cevin.jqueue.core.spi;

/**
 * Optional extension of {@link QueueConnector} that declares its own driver name,
 * allowing automatic registration from Spring Boot beans or plugin registries
 * without manually binding the driver string.
 */
public interface NamedQueueConnector extends QueueConnector {

    /**
     * Driver name referenced by {@code jqueue.connections.<name>.driver}.
     */
    String driverName();
}
