package io.github.cevin.jqueue.cloudflare;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;

/**
 * Laravel-style service provider for registering the {@code cloudflare} driver.
 */
public class CloudflareQueueServiceProvider implements QueueServiceProvider {

    private final CloudflareQueueClient defaultClient;

    public CloudflareQueueServiceProvider() {

        this(null);
    }

    public CloudflareQueueServiceProvider(CloudflareQueueClient defaultClient) {

        this.defaultClient = defaultClient;
    }

    @Override
    public void register(QueueManager manager) {

        manager.addConnector("cloudflare", createConnector(manager));
    }

    protected CloudflareConnector createConnector(QueueManager manager) {

        return new CloudflareConnector(manager, defaultClient);
    }
}
