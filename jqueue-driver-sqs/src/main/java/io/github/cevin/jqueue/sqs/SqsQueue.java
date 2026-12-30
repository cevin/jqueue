package io.github.cevin.jqueue.sqs;

import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Pure Java AWS SQS queue driver mirroring Laravel's Illuminate\Queue\SqsQueue.
 * Works with either the built-in {@link SimpleSqsHttpClient} (zero AWS SDK dependency)
 * or {@link AwsSdkSqsAdapter}.
 */
public class SqsQueue extends AbstractQueue {

    private boolean ownsClient;

    void setOwnsClient(boolean ownsClient) {
        this.ownsClient = ownsClient;
    }

    private static final int MAX_SQS_DELAY_SECONDS = 900;

    private final SqsOperations sqsOperations;
    private final String prefix;
    private final String suffix;
    private final int waitTimeSeconds;
    private final int pullBatchSize;
    private final ReentrantLock pollLock = new ReentrantLock();
    private final Map<String, String> queueUrlCache = new ConcurrentHashMap<>();
    private final Map<String, BlockingQueue<SqsOperations.ReceivedMessage>> buffers = new ConcurrentHashMap<>();

    public SqsQueue(String connectionName,
                    String defaultQueue,
                    JobSerializer serializer,
                    SqsOperations sqsOperations,
                    String prefix,
                    String suffix,
                    int waitTimeSeconds) {
        this(connectionName, defaultQueue, serializer, sqsOperations, prefix, suffix, waitTimeSeconds, 1);
    }

    public SqsQueue(String connectionName,
                    String defaultQueue,
                    JobSerializer serializer,
                    SqsOperations sqsOperations,
                    String prefix,
                    String suffix,
                    int waitTimeSeconds,
                    int pullBatchSize) {

        super(connectionName, defaultQueue, serializer);
        this.sqsOperations = Objects.requireNonNull(sqsOperations, "sqsOperations must not be null");
        this.prefix = prefix == null ? "" : prefix;
        this.suffix = suffix == null ? "" : suffix;
        this.waitTimeSeconds = Math.max(0, Math.min(20, waitTimeSeconds));
        this.pullBatchSize = Math.max(1, Math.min(SqsOperations.MAX_RECEIVE_BATCH_SIZE, pullBatchSize));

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
                new AwsSdkSqsAdapter(sqsClient, ownsClient), prefix, suffix, waitTimeSeconds, 1);

    }

    public SqsOperations getSqsOperations() {
        return sqsOperations;
    }

    public int getPullBatchSize() {
        return pullBatchSize;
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
        SqsOperations.ReceivedMessage msg = receiveNextMessage(url);

        if (msg == null) {
            return null;
        }

        JobPayload payload = deserializePayload(msg.body());
        return new SqsJob(this, queue, url, getConnectionName(),
                msg.messageId(), msg.receiptHandle(), msg.body(), payload, msg.approximateReceiveCount());

    }

    private SqsOperations.ReceivedMessage receiveNextMessage(String queueUrl) {

        if (pullBatchSize <= 1) {
            return sqsOperations.receiveOne(queueUrl, waitTimeSeconds);
        }

        BlockingQueue<SqsOperations.ReceivedMessage> buffer =
                buffers.computeIfAbsent(queueUrl, k -> new LinkedBlockingQueue<>());
        SqsOperations.ReceivedMessage msg = buffer.poll();

        if (msg != null) {
            return msg;
        }

        pollLock.lock();

        try {

            msg = buffer.poll();

            if (msg == null) {
                List<SqsOperations.ReceivedMessage> batch =
                        sqsOperations.receiveBatch(queueUrl, waitTimeSeconds, pullBatchSize);

                if (batch != null) {
                    for (SqsOperations.ReceivedMessage item : batch) {
                        buffer.offer(item);
                    }
                }

                msg = buffer.poll();
            }

            return msg;

        } finally {
            pollLock.unlock();
        }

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

        buffers.clear();
        if (ownsClient) {
            sqsOperations.close();
        }

    }
}
