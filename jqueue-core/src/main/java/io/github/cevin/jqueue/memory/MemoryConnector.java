package io.github.cevin.jqueue.memory;

import io.github.cevin.jqueue.core.Queue;
import io.github.cevin.jqueue.core.QueueConnectionConfig;
import io.github.cevin.jqueue.core.QueueConnector;
import io.github.cevin.jqueue.core.QueueManager;

/**
 * Connector for {@link MemoryQueue}.
 */
public class MemoryConnector implements QueueConnector {

    private final QueueManager queueManager;

    public MemoryConnector(QueueManager queueManager) {

        this.queueManager = queueManager;
    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        return new MemoryQueue(
                config.getName(),
                config.getDefaultQueue(),
                config.getRetryAfter(),
                queueManager.getSerializer()
        );
    }
}
