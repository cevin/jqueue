package io.github.cevin.jqueue.rabbitmq;

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.QueueConnector;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;

import java.io.IOException;
import java.util.concurrent.TimeoutException;

/**
 * Connector for {@link RabbitMqQueue}.
 */
public class RabbitMqConnector implements QueueConnector {

    private final QueueManager queueManager;
    private final Connection defaultConnection;

    private final ConnectionFactory defaultFactory;

    public RabbitMqConnector(QueueManager queueManager) {
        this(queueManager, null);
    }

    public RabbitMqConnector(QueueManager queueManager, Connection defaultConnection) {
        this(queueManager, defaultConnection, null);
    }

    public RabbitMqConnector(QueueManager queueManager, Connection defaultConnection, ConnectionFactory defaultFactory) {

        this.defaultFactory = defaultFactory;
        this.queueManager = queueManager;
        this.defaultConnection = defaultConnection;

    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        Connection optionConn = config.getOption("connection", Connection.class);
        ConnectionFactory factory = config.getOption("connectionFactory", ConnectionFactory.class);
        boolean useDefaults = !config.hasOption("uri", "host", "port");
        boolean ownsConnection = false;
        Connection connection;

        if (optionConn != null) {
            connection = optionConn;
        } else if (factory != null) {
            connection = openConnection(factory);
            ownsConnection = true;
        } else if (useDefaults && defaultConnection != null) {
            connection = defaultConnection;
        } else {
            connection = useDefaults && defaultFactory != null ? openConnection(defaultFactory) : createConnection(config);
            ownsConnection = true;
        }

        return createQueue(config, connection, ownsConnection);

    }

    protected Queue createQueue(QueueConnectionConfig config, Connection connection, boolean ownsConnection) {

        return new RabbitMqQueue(
                config.getName(),
                config.getDefaultQueue(),
                queueManager.getSerializer(),
                connection,
                ownsConnection,
                config.getBoolean("autoDeclare", true),
                config.getString("delayQueueSuffix", ".delay")
        );

    }

    protected Connection createConnection(QueueConnectionConfig config) {

        ConnectionFactory factory = new ConnectionFactory();
        String uri = config.getString("uri", null);

        if (uri != null && !uri.isBlank()) {
            try {
                factory.setUri(uri);
            } catch (Exception e) {
                throw new QueueException("Invalid RabbitMQ URI: " + uri, e);
            }
        } else {
            factory.setHost(config.getString("host", "localhost"));
            factory.setPort(config.getInt("port", 5672));
            factory.setUsername(config.getString("username", "guest"));
            factory.setPassword(config.getString("password", "guest"));
            factory.setVirtualHost(config.getString("virtualHost", "/"));
        }

        if (config.getBoolean("ssl", false)) {
            try {
                factory.useSslProtocol();
            } catch (Exception e) {
                throw new QueueException("Failed to enable SSL for RabbitMQ connection", e);
            }
        }

        int connectionTimeoutMillis = config.getInt("connectionTimeoutMillis", 0);

        if (connectionTimeoutMillis > 0) {
            factory.setConnectionTimeout(connectionTimeoutMillis);
        }

        int handshakeTimeoutMillis = config.getInt("handshakeTimeoutMillis", 0);

        if (handshakeTimeoutMillis > 0) {
            factory.setHandshakeTimeout(handshakeTimeoutMillis);
        }

        int requestedHeartbeatSeconds = config.getInt("requestedHeartbeatSeconds", -1);

        if (requestedHeartbeatSeconds >= 0) {
            factory.setRequestedHeartbeat(requestedHeartbeatSeconds);
        }

        factory.setAutomaticRecoveryEnabled(config.getBoolean("automaticRecoveryEnabled", true));
        long networkRecoveryIntervalMillis = config.getLong("networkRecoveryIntervalMillis", 0L);

        if (networkRecoveryIntervalMillis > 0L) {
            factory.setNetworkRecoveryInterval(networkRecoveryIntervalMillis);
        }

        return openConnection(factory);

    }

    protected Connection openConnection(ConnectionFactory factory) {

        try {
            return factory.newConnection();
        } catch (IOException | TimeoutException e) {
            throw new QueueException("Failed to connect to RabbitMQ broker", e);
        }

    }
}
