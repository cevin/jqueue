package io.github.cevin.jqueue.mns;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.http.HttpTransport;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.QueueConnector;

import java.time.Duration;

/**
 * Connector for {@link AliyunMnsQueue}.
 * Accepts a pre-created {@link AliyunMnsClient} via option or constructor, or constructs
 * the zero-SDK {@link JdkAliyunMnsClient} using {@code endpoint}, {@code accessKeyId},
 * and {@code accessKeySecret}.
 */
public class AliyunMnsConnector implements QueueConnector {

    private final QueueManager queueManager;
    private final AliyunMnsClient defaultClient;

    public AliyunMnsConnector(QueueManager queueManager) {
        this(queueManager, null);
    }

    public AliyunMnsConnector(QueueManager queueManager, AliyunMnsClient defaultClient) {

        this.queueManager = queueManager;
        this.defaultClient = defaultClient;

    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        AliyunMnsClient optionClient = resolveOptionClient(config);
        AliyunMnsClient client;
        boolean ownsClient = false;

        if (optionClient != null) {
            client = optionClient;
        } else if (defaultClient != null && !config.hasOption("endpoint")) {
            client = defaultClient;
        } else {
            client = createClient(config);
            ownsClient = true;
        }

        int waitSeconds = config.getInt("waitSeconds", 0);
        int priority = config.getInt("priority", 8);
        int pullBatchSize = config.getInt("pullBatchSize", 1);

        return new AliyunMnsQueue(
                config.getName(),
                config.getDefaultQueue(),
                queueManager.getSerializer(),
                client,
                ownsClient,
                waitSeconds,
                priority,
                pullBatchSize
        );

    }

    @Override
    public void validateConfig(QueueConnectionConfig config) {

        AliyunMnsClient optionClient = resolveOptionClient(config);

        if (optionClient != null || (defaultClient != null && !config.hasOption("endpoint"))) {
            return;
        }

        requireOption(config, "endpoint");
        requireOption(config, "accessKeyId");
        requireOption(config, "accessKeySecret");

    }

    private AliyunMnsClient resolveOptionClient(QueueConnectionConfig config) {

        Object raw = config.getOption("client");

        if (raw == null) {
            return null;
        }

        if (!(raw instanceof AliyunMnsClient client)) {
            throw new QueueException(
                    "Option 'client' on Aliyun MNS connection '" + config.getName()
                            + "' must implement AliyunMnsClient, got: " + raw.getClass().getName()
            );
        }

        return client;

    }

    private String requireOption(QueueConnectionConfig config, String key) {

        String value = config.getString(key, null);

        if (value == null || value.isBlank()) {
            throw new QueueException(
                    "Aliyun MNS connection '" + config.getName() + "' requires option '" + key + "'"
            );
        }

        return value;

    }

    protected AliyunMnsClient createClient(QueueConnectionConfig config) {

        String endpoint = requireOption(config, "endpoint");
        String accessKeyId = requireOption(config, "accessKeyId");
        String accessKeySecret = requireOption(config, "accessKeySecret");
        String securityToken = config.getString("securityToken", null);
        boolean base64Encode = config.getBoolean("base64Encode", true);
        Duration timeout = config.getOption("timeout") != null
                ? config.getDuration("timeout", Duration.ofSeconds(30))
                : Duration.ofSeconds(config.getLong("timeoutSeconds", 30L));
        HttpTransport httpTransport = resolveHttpTransport(config);

        return new JdkAliyunMnsClient(
                endpoint,
                accessKeyId,
                accessKeySecret,
                securityToken,
                base64Encode,
                timeout,
                httpTransport
        );

    }

    protected HttpTransport resolveHttpTransport(QueueConnectionConfig config) {

        HttpTransport optionTransport = config.getOption("httpTransport", HttpTransport.class);
        return optionTransport != null ? optionTransport : queueManager.getHttpTransport();

    }
}
