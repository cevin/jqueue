package io.github.cevin.jqueue.mns;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;

/**
 * Service provider for registering the {@code aliyun-mns} driver.
 */
public class AliyunMnsQueueServiceProvider implements QueueServiceProvider {

    private final AliyunMnsClient defaultClient;

    public AliyunMnsQueueServiceProvider() {
        this(null);
    }

    public AliyunMnsQueueServiceProvider(AliyunMnsClient defaultClient) {
        this.defaultClient = defaultClient;
    }

    @Override
    public void register(QueueManager manager) {
        manager.addConnector("aliyun-mns", createConnector(manager));
    }

    protected AliyunMnsConnector createConnector(QueueManager manager) {
        return new AliyunMnsConnector(manager, defaultClient);
    }
}
