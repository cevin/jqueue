package io.github.cevin.jqueue.rabbitmq;

import com.rabbitmq.client.Connection;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;

/**
 * Laravel-style service provider for registering the {@code rabbitmq} driver.
 */
public class RabbitMqQueueServiceProvider implements QueueServiceProvider {

    private final Connection defaultConnection;

    public RabbitMqQueueServiceProvider() {

        this(null);
    }

    public RabbitMqQueueServiceProvider(Connection defaultConnection) {

        this.defaultConnection = defaultConnection;
    }

    @Override
    public void register(QueueManager manager) {

        manager.addConnector("rabbitmq", createConnector(manager));
    }

    protected RabbitMqConnector createConnector(QueueManager manager) {

        return new RabbitMqConnector(manager, defaultConnection);
    }
}
