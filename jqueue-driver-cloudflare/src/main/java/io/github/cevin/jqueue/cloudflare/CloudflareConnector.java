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

    @Override
    public void validateConfig(QueueConnectionConfig config) {

        Object rawClient = config.getOption("client");

        if (rawClient != null && !(rawClient instanceof CloudflareQueueClient)) {
            throw new QueueException(
                    "Option 'client' on Cloudflare connection '" + config.getName()
                            + "' must implement CloudflareQueueClient, got: " + rawClient.getClass().getName()
            );
        }

        String contentType = config.getString("contentType", JdkCloudflareQueueClient.DEFAULT_CONTENT_TYPE);

        if (contentType != null && !contentType.isBlank()) {
            String normalized = contentType.trim().toLowerCase();

            if (!"text".equals(normalized) && !"json".equals(normalized)) {
                throw new QueueException(
                        "Option 'contentType' on Cloudflare connection '" + config.getName()
                                + "' must be 'text' or 'json', got: " + contentType
                );
            }
        }

        if (rawClient != null || (defaultClient != null && !config.hasOption("endpoint"))) {
            return;
        }

        String accountId = config.getString("accountId", null);
        String apiToken = config.getString("apiToken", null);
        String authEmail = config.getString("authEmail", null);
        String authKey = config.getString("authKey", null);
        boolean hasToken = apiToken != null && !apiToken.isBlank();
        boolean hasGlobalKey = authEmail != null && !authEmail.isBlank() && authKey != null && !authKey.isBlank();

        if (accountId == null || accountId.isBlank() || (!hasToken && !hasGlobalKey)) {
            throw new QueueException(
                    "Cloudflare connection '" + config.getName()
                            + "' requires 'accountId' and either 'apiToken' or 'authEmail'+'authKey'"
            );
        }

    }

    protected CloudflareQueueClient resolveClient(QueueConnectionConfig config) {

        Object rawClient = config.getOption("client");

        if (rawClient != null) {
            if (!(rawClient instanceof CloudflareQueueClient client)) {
                throw new QueueException(
                        "Option 'client' on Cloudflare connection '" + config.getName()
                                + "' must implement CloudflareQueueClient, got: " + rawClient.getClass().getName()
                );
            }

            return client;
        }

        String accountId = config.getString("accountId", null);
        String apiToken = config.getString("apiToken", null);
        String authEmail = config.getString("authEmail", null);
        String authKey = config.getString("authKey", null);
        boolean hasToken = apiToken != null && !apiToken.isBlank();
        boolean hasGlobalKey = authEmail != null && !authEmail.isBlank() && authKey != null && !authKey.isBlank();

        if (accountId != null && !accountId.isBlank() && (hasToken || hasGlobalKey)) {
            return createHttpClient(config, accountId, apiToken, authEmail, authKey);
        }

        if (defaultClient != null && !config.hasOption("endpoint")) {
            return defaultClient;
        }

        throw new QueueException(
                "Cloudflare queue requires either 'client' or 'accountId' with 'apiToken' or 'authEmail'+'authKey' options"
        );

    }

    protected CloudflareQueueClient createHttpClient(QueueConnectionConfig config, String accountId, String apiToken) {
        return createHttpClient(config, accountId, apiToken, null, null);
    }

    protected CloudflareQueueClient createHttpClient(QueueConnectionConfig config,
                                                     String accountId,
                                                     String apiToken,
                                                     String authEmail,
                                                     String authKey) {

        io.github.cevin.jqueue.core.http.HttpTransport transport =
                config.getOption("httpTransport", io.github.cevin.jqueue.core.http.HttpTransport.class);

        if (transport == null) {
            transport = queueManager.getHttpTransport();
        }

        Duration timeout = config.getOption("timeout") != null
                ? config.getDuration("timeout", Duration.ofSeconds(30))
                : Duration.ofSeconds(config.getLong("timeoutSeconds", 30L));
        String contentType = config.getString("contentType", JdkCloudflareQueueClient.DEFAULT_CONTENT_TYPE);

        return new JdkCloudflareQueueClient(
                config.getString("endpoint", JdkCloudflareQueueClient.DEFAULT_BASE_URL),
                accountId,
                apiToken,
                authEmail,
                authKey,
                contentType,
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

        CloudflareQueue queue = new CloudflareQueue(
                config.getName(),
                config.getDefaultQueue(),
                config.getDuration("visibilityTimeout", Duration.ofSeconds(30)),
                queueManager.getSerializer(),
                client,
                queueIds,
                config.getInt("pullBatchSize", 1)
        );
        queue.setOwnsClient(client != defaultClient && !config.hasOption("client"));
        return queue;

    }
}
