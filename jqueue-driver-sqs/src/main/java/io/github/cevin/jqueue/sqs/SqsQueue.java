package io.github.cevin.jqueue.sqs;

import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Pure Java AWS SQS queue driver mirroring Laravel's Illuminate\Queue\SqsQueue.
 * Works with either the built-in {@link SimpleSqsHttpClient} (zero AWS SDK dependency)
 * or {@link AwsSdkSqsAdapter}.
 */
public class SqsQueue extends AbstractQueue {

    private static final int MAX_SQS_DELAY_SECONDS = 900;

    private final SqsOperations sqsOperations;
    private final String prefix;
    private final String suffix;
    private final int waitTimeSeconds;
    private final Map<String, String> queueUrlCache = new ConcurrentHashMap<>();

    public SqsQueue(String connectionName,
                    String defaultQueue,
                    JobSerializer serializer,
                    SqsOperations sqsOperations,
                    String prefix,
                    String suffix,
                    int waitTimeSeconds) {

        super(connectionName, defaultQueue, serializer);
        this.sqsOperations = Objects.requireNonNull(sqsOperations, "sqsOperations must not be null");
        this.prefix = prefix == null ? "" : prefix;
        this.suffix = suffix == null ? "" : suffix;
        this.waitTimeSeconds = Math.max(0, Math.min(20, waitTimeSeconds));

    }

    public SqsQueue(String connectionName,
                    String defaultQueue,
                    JobSerializer serializer,
                    SqsClient sqsClient,
                    boolean ownsClient,
                    String prefix,
                    String suffix,
                    int waitTimeSeconds) {

        this(connectionName, defaultQueue, serializer,
                new AwsSdkSqsAdapter(sqsClient, ownsClient), prefix, suffix, waitTimeSeconds);

    }

    public SqsOperations getSqsOperations() {
        return sqsOperations;
    }

    protected String resolveQueueUrl(String queue) {

        String target = resolveQueue(queue);

        if (target.startsWith("http://") || target.startsWith("https://")) {
            return target;
        }

        return queueUrlCache.computeIfAbsent(target, name -> {
            String fullName = name + suffix;

            if (!prefix.isBlank()) {
                return prefix.endsWith("/") ? prefix + fullName : prefix + "/" + fullName;
            }

            return sqsOperations.getQueueUrl(fullName);
        });

    }

    @Override
    protected String doPush(String queue, JobPayload payload) {
        return pushRaw(queue, serializePayload(payload));
    }

    @Override
    public String pushRaw(String queue, String rawPayload) {
        return sqsOperations.sendMessage(resolveQueueUrl(queue), rawPayload, 0);
    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {

        int delaySeconds = (int) Math.min(MAX_SQS_DELAY_SECONDS, Math.max(0L, delay.toSeconds()));
        return sqsOperations.sendMessage(resolveQueueUrl(queue), serializePayload(payload), delaySeconds);

    }

    @Override
    protected Job doPop(String queue) {

        String url = resolveQueueUrl(queue);
        SqsOperations.ReceivedMessage msg = sqsOperations.receiveOne(url, waitTimeSeconds);

        if (msg == null) {
            return null;
        }

        JobPayload payload = deserializePayload(msg.body());
        return new SqsJob(this, queue, url, getConnectionName(),
                msg.messageId(), msg.receiptHandle(), msg.body(), payload, msg.approximateReceiveCount());

    }

    protected void deleteMessage(String queueUrl, String receiptHandle) {
        sqsOperations.deleteMessage(queueUrl, receiptHandle);
    }

    protected void releaseMessage(String queueUrl, String receiptHandle, Duration delay) {
        sqsOperations.changeMessageVisibility(queueUrl, receiptHandle, delay);
    }

    @Override
    public long size(String queue) {
        return sqsOperations.getQueueSize(resolveQueueUrl(queue));
    }

    @Override
    public void close() {
        sqsOperations.close();
    }
}
