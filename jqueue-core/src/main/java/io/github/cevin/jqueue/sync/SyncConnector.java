package io.github.cevin.jqueue.sync;

import io.github.cevin.jqueue.core.Queue;
import io.github.cevin.jqueue.core.QueueConnectionConfig;
import io.github.cevin.jqueue.core.QueueConnector;
import io.github.cevin.jqueue.core.QueueManager;

/**
 * Connector for {@link SyncQueue}.
 */
public class SyncConnector implements QueueConnector {

    private final QueueManager queueManager;

    public SyncConnector(QueueManager queueManager) {

        this.queueManager = queueManager;
    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        return new SyncQueue(config.getName(), config.getDefaultQueue(), queueManager);
    }
}
