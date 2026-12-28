package io.github.cevin.jqueue.mns;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.serialization.JobSerializer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Pure Java Aliyun Message Service (MNS) queue driver backed by {@link AliyunMnsClient}.
 */
public class AliyunMnsQueue extends AbstractQueue {

    private final AliyunMnsClient client;
    private final boolean ownsClient;
    private final int waitSeconds;
    private final int priority;
    private final int pullBatchSize;
    private final ReentrantLock pollLock = new ReentrantLock();
    private final Map<String, BlockingQueue<AliyunMnsClient.ReceivedMessage>> buffers = new ConcurrentHashMap<>();

    public AliyunMnsQueue(String connectionName,
                          String defaultQueue,
                          JobSerializer serializer,
                          AliyunMnsClient client,
                          boolean ownsClient,
                          int waitSeconds,
                          int priority) {
        this(connectionName, defaultQueue, serializer, client, ownsClient, waitSeconds, priority, 1);
    }

    public AliyunMnsQueue(String connectionName,
                          String defaultQueue,
                          JobSerializer serializer,
                          AliyunMnsClient client,
                          boolean ownsClient,
                          int waitSeconds,
                          int priority,
                          int pullBatchSize) {

        super(connectionName, defaultQueue, serializer);
        this.client = Objects.requireNonNull(client, "client must not be null");
        this.ownsClient = ownsClient;
        this.waitSeconds = Math.min(30, Math.max(0, waitSeconds));
        this.priority = Math.min(16, Math.max(1, priority));
        this.pullBatchSize = Math.max(1, Math.min(AliyunMnsClient.MAX_RECEIVE_BATCH_SIZE, pullBatchSize));

    }

    public AliyunMnsClient getClient() {
        return client;
    }

    public int getPullBatchSize() {
        return pullBatchSize;
    }

    @Override
    protected String doPush(String queue, JobPayload payload) {

        String id = client.sendMessage(queue, serializePayload(payload), 0, priority);
        return id != null ? id : payload.getId();

    }

    @Override
    public String pushRaw(String queue, String rawPayload) {

        String target = resolveQueue(queue);
        String id = client.sendMessage(target, rawPayload, 0, priority);
        return id != null ? id : deserializePayload(rawPayload).getId();

    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {

        int delaySeconds = AliyunMnsClient.normalizeDelaySeconds(delay);
        String id = client.sendMessage(queue, serializePayload(payload), delaySeconds, priority);
        return id != null ? id : payload.getId();

    }

    @Override
    protected Job doPop(String queue) {

        String targetQueue = resolveQueue(queue);
        AliyunMnsClient.ReceivedMessage msg = receiveNextMessage(targetQueue);

        if (msg == null) {
            return null;
        }

        JobPayload payload = deserializePayload(msg.body());
        return new AliyunMnsJob(this, queue, getConnectionName(),
                msg.messageId(), msg.receiptHandle(), msg.body(), payload, msg.dequeueCount());

    }

    private AliyunMnsClient.ReceivedMessage receiveNextMessage(String targetQueue) {

        if (pullBatchSize <= 1) {
            return client.receiveMessage(targetQueue, waitSeconds);
        }

        BlockingQueue<AliyunMnsClient.ReceivedMessage> buffer =
                buffers.computeIfAbsent(targetQueue, k -> new LinkedBlockingQueue<>());
        AliyunMnsClient.ReceivedMessage msg = buffer.poll();

        if (msg != null) {
            return msg;
        }

        pollLock.lock();

        try {

            msg = buffer.poll();

            if (msg == null) {
                List<AliyunMnsClient.ReceivedMessage> batch =
                        client.batchReceiveMessages(targetQueue, waitSeconds, pullBatchSize);

                if (batch != null) {
                    for (AliyunMnsClient.ReceivedMessage item : batch) {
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

    protected void deleteMessage(String queue, String receiptHandle) {
        client.deleteMessage(resolveQueue(queue), receiptHandle);
    }

    protected void releaseMessage(String queue, String receiptHandle, Duration delay) {

        int visibilitySeconds = AliyunMnsClient.normalizeVisibilitySeconds(delay);
        client.changeMessageVisibility(resolveQueue(queue), receiptHandle, visibilitySeconds);

    }

    @Override
    public long size(String queue) {
        return client.getQueueSize(resolveQueue(queue));
    }

    @Override
    public void close() {

        buffers.clear();

        if (ownsClient) {
            client.close();
        }

    }
}
