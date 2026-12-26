package io.github.cevin.jqueue.core;

/**
 * Laravel-style service provider for registering or replacing JQueue components
 * (connectors, serializer, failed job provider, consumer registry, worker factory, hooks)
 * in a modular and extensible way.
 */
public interface QueueServiceProvider {

    /**
     * Execution order (lower runs first, higher can override earlier providers).
     */
    default int order() {

        return 0;
    }

    /**
     * Register drivers, bindings, and default services.
     */
    void register(QueueManager manager);

    /**
     * Optional boot phase called after all providers have registered.
     */
    default void boot(QueueManager manager) {

        // Extension point
    }
}
