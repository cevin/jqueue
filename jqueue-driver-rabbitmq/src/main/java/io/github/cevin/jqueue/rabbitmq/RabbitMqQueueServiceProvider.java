package io.github.cevin.jqueue.rabbitmq;

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;

/**
 * Laravel-style service provider for registering the {@code rabbitmq} driver.
 */
public class RabbitMqQueueServiceProvider implements QueueServiceProvider {

    private final Connection defaultConnection;
    private final ConnectionFactory defaultFactory;

    public RabbitMqQueueServiceProvider() {
        this(null);
    }

    public RabbitMqQueueServiceProvider(Connection defaultConnection) {
        this(defaultConnection, null);
    }

    public RabbitMqQueueServiceProvider(Connection defaultConnection, ConnectionFactory defaultFactory) {

        this.defaultConnection = defaultConnection;
        this.defaultFactory = defaultFactory;

    }

    @Override
    public void register(QueueManager manager) {
        manager.addConnector("rabbitmq", createConnector(manager));
    }

    protected RabbitMqConnector createConnector(QueueManager manager) {
        return new RabbitMqConnector(manager, defaultConnection, defaultFactory);
    }
}
