package io.github.cevin.jqueue.sqs;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;
import software.amazon.awssdk.services.sqs.SqsClient;

/**
 * Laravel-style service provider for registering the {@code sqs} driver
 * (supports both {@link SimpleSqsHttpClient} and optional AWS SDK {@link SqsClient}).
 */
public class SqsQueueServiceProvider implements QueueServiceProvider {

    private final SqsOperations defaultOperations;

    public SqsQueueServiceProvider() {

        this((SqsOperations) null);
    }

    public SqsQueueServiceProvider(SqsOperations defaultOperations) {

        this.defaultOperations = defaultOperations;
    }

    public SqsQueueServiceProvider(SqsClient defaultClient) {

        this(defaultClient == null ? null : new AwsSdkSqsAdapter(defaultClient, false));
    }

    @Override
    public void register(QueueManager manager) {

        manager.addConnector("sqs", createConnector(manager));
    }

    protected SqsConnector createConnector(QueueManager manager) {

        return new SqsConnector(manager, defaultOperations);
    }
}
