package io.github.cevin.jqueue.sqs;

import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.QueueConnector;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.time.Duration;

/**
 * Connector for {@link SqsQueue}.
 * Resolution order:
 * <ol>
 *     <li>{@code sqsOperations} option ({@link SqsOperations})</li>
 *     <li>{@code sqsClient} option (AWS SDK v2 {@link SqsClient})</li>
 *     <li>{@code accessKey} + {@code secretKey} options (uses built-in zero-SDK {@link SimpleSqsHttpClient})</li>
 *     <li>default {@link SqsOperations} injected via constructor / Spring / Solon</li>
 *     <li>fallback AWS SDK default credential chain (only if AWS SDK is on classpath)</li>
 * </ol>
 */
public class SqsConnector implements QueueConnector {

    private final QueueManager queueManager;
    private final SqsOperations defaultOperations;

    public SqsConnector(QueueManager queueManager) {
        this(queueManager, (SqsOperations) null);
    }

    public SqsConnector(QueueManager queueManager, SqsOperations defaultOperations) {

        this.queueManager = queueManager;
        this.defaultOperations = defaultOperations;

    }

    public SqsConnector(QueueManager queueManager, SqsClient defaultClient) {
        this(queueManager, defaultClient == null ? null : new AwsSdkSqsAdapter(defaultClient, false));
    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        SqsOperations operations = resolveOperations(config);
        return createQueue(config, operations);

    }

    protected SqsOperations resolveOperations(QueueConnectionConfig config) {

        SqsOperations opsOpt = config.getOption("sqsOperations", SqsOperations.class);

        if (opsOpt != null) {
            return opsOpt;
        }

        Object clientOpt = config.getOption("sqsClient");

        if (clientOpt != null) {
            return AwsSdkFactoryBridge.wrapClient(clientOpt);
        }

        String accessKey = config.getString("accessKey", null);
        String secretKey = config.getString("secretKey", null);

        if (accessKey != null && !accessKey.isBlank() && secretKey != null && !secretKey.isBlank()) {
            return createSimpleHttpClient(config, accessKey, secretKey);
        }

        if (defaultOperations != null && !config.hasOption("endpoint")) {
            return defaultOperations;
        }

        if (AwsSdkFactoryBridge.isAwsSdkPresent()) {
            return AwsSdkFactoryBridge.createDefault(config);
        }

        throw new QueueException(
                "SQS queue requires either 'sqsOperations', 'sqsClient', 'accessKey'/'secretKey' (for SimpleSqsHttpClient), "
                        + "or AWS SDK v2 on the classpath"
        );

    }

    protected SqsOperations createSimpleHttpClient(QueueConnectionConfig config, String accessKey, String secretKey) {

        io.github.cevin.jqueue.core.http.HttpTransport transport =
                config.getOption("httpTransport", io.github.cevin.jqueue.core.http.HttpTransport.class);

        if (transport == null) {
            transport = queueManager.getHttpTransport();
        }

        Duration timeout = config.getOption("timeout") != null
                ? config.getDuration("timeout", Duration.ofSeconds(30))
                : Duration.ofSeconds(config.getLong("timeoutSeconds", 30L));

        return new SimpleSqsHttpClient(
                accessKey,
                secretKey,
                config.getString("sessionToken", null),
                config.getString("region", "us-east-1"),
                config.getString("endpoint", null),
                timeout,
                transport
        );

    }

    protected Queue createQueue(QueueConnectionConfig config, SqsOperations operations) {

        SqsQueue queue = new SqsQueue(
                config.getName(),
                config.getDefaultQueue(),
                queueManager.getSerializer(),
                operations,
                config.getString("prefix", ""),
                config.getString("suffix", ""),
                config.getInt("waitTimeSeconds", 0),
                config.getInt("pullBatchSize", 1)
        );
        queue.setOwnsClient(operations != defaultOperations && !config.hasOption("sqsOperations", "sqsClient"));
        return queue;

    }

    static final class AwsSdkFactoryBridge {
        private static final boolean PRESENT = check();

        private AwsSdkFactoryBridge() {
        }

        private static boolean check() {

            try {

                Class.forName("software.amazon.awssdk.services.sqs.SqsClient",
                        false, AwsSdkFactoryBridge.class.getClassLoader());
                return true;

            } catch (ClassNotFoundException e) {
                return false;
            }

        }

        static boolean isAwsSdkPresent() {
            return PRESENT;
        }

        static SqsOperations wrapClient(Object client) {
            return new AwsSdkSqsAdapter((SqsClient) client, false);
        }

        static SqsOperations createDefault(QueueConnectionConfig config) {
            var builder = SqsClient.builder();
            String region = config.getString("region", null);

            if (region != null && !region.isBlank()) {
                builder.region(software.amazon.awssdk.regions.Region.of(region));
            }

            String endpoint = config.getString("endpoint", null);

            if (endpoint != null && !endpoint.isBlank()) {
                builder.endpointOverride(java.net.URI.create(endpoint));
            }

            return new AwsSdkSqsAdapter(builder.build(), true);
        }
    }
}
