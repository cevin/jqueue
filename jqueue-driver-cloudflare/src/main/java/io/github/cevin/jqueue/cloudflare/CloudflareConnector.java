package io.github.cevin.jqueue.cloudflare;

import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.QueueConnector;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Connector for {@link CloudflareQueue}.
 * Resolution order:
 * <ol>
 *     <li>{@code client} option ({@link CloudflareQueueClient})</li>
 *     <li>{@code accountId} + {@code apiToken} options (built-in {@link JdkCloudflareQueueClient})</li>
 *     <li>default {@link CloudflareQueueClient} injected via constructor / Spring / Solon</li>
 * </ol>
 */
public class CloudflareConnector implements QueueConnector {

    private final QueueManager queueManager;
    private final CloudflareQueueClient defaultClient;

    public CloudflareConnector(QueueManager queueManager) {
        this(queueManager, null);
    }

    public CloudflareConnector(QueueManager queueManager, CloudflareQueueClient defaultClient) {

        this.queueManager = queueManager;
        this.defaultClient = defaultClient;

    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        CloudflareQueueClient client = resolveClient(config);
        return createQueue(config, client);

    }

    protected CloudflareQueueClient resolveClient(QueueConnectionConfig config) {

        CloudflareQueueClient optionClient = config.getOption("client", CloudflareQueueClient.class);

        if (optionClient != null) {
            return optionClient;
        }

        String accountId = config.getString("accountId", null);
        String apiToken = config.getString("apiToken", null);

        if (accountId != null && !accountId.isBlank() && apiToken != null && !apiToken.isBlank()) {
            return createHttpClient(config, accountId, apiToken);
        }

        if (defaultClient != null) {
            return defaultClient;
        }

        throw new QueueException("Cloudflare queue requires either 'client' or 'accountId'+'apiToken' options");

    }

    protected CloudflareQueueClient createHttpClient(QueueConnectionConfig config, String accountId, String apiToken) {

        io.github.cevin.jqueue.core.http.HttpTransport transport =
                config.getOption("httpTransport", io.github.cevin.jqueue.core.http.HttpTransport.class);

        if (transport == null) {
            transport = queueManager.getHttpTransport();
        }

        Duration timeout = config.getOption("timeout") != null
                ? config.getDuration("timeout", Duration.ofSeconds(30))
                : Duration.ofSeconds(config.getLong("timeoutSeconds", 30L));

        return new JdkCloudflareQueueClient(
                config.getString("endpoint", JdkCloudflareQueueClient.DEFAULT_BASE_URL),
                accountId,
                apiToken,
                timeout,
                transport
        );

    }

    protected Queue createQueue(QueueConnectionConfig config, CloudflareQueueClient client) {

        Map<String, String> queueIds = new LinkedHashMap<>();
        Object mapOpt = config.getOption("queueIds");

        if (mapOpt instanceof Map<?, ?> rawMap) {
            rawMap.forEach((k, v) -> queueIds.put(String.valueOf(k), String.valueOf(v)));
        }

        String singleQueueId = config.getString("queueId", null);

        if (singleQueueId != null && !singleQueueId.isBlank()) {
            queueIds.putIfAbsent(config.getDefaultQueue(), singleQueueId);
        }

        return new CloudflareQueue(
                config.getName(),
                config.getDefaultQueue(),
                config.getDuration("visibilityTimeout", Duration.ofSeconds(30)),
                queueManager.getSerializer(),
                client,
                queueIds
        );

    }
}
