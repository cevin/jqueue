package io.github.cevin.jqueue.mns;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.serialization.JobSerializer;

import java.time.Duration;
import java.util.Objects;

/**
 * Pure Java Aliyun Message Service (MNS) queue driver backed by {@link AliyunMnsClient}.
 */
public class AliyunMnsQueue extends AbstractQueue {

    private final AliyunMnsClient client;
    private final boolean ownsClient;
    private final int waitSeconds;
    private final int priority;

    public AliyunMnsQueue(String connectionName,
                          String defaultQueue,
                          JobSerializer serializer,
                          AliyunMnsClient client,
                          boolean ownsClient,
                          int waitSeconds,
                          int priority) {

        super(connectionName, defaultQueue, serializer);
        this.client = Objects.requireNonNull(client, "client must not be null");
        this.ownsClient = ownsClient;
        this.waitSeconds = Math.min(30, Math.max(0, waitSeconds));
        this.priority = Math.min(16, Math.max(1, priority));

    }

    public AliyunMnsClient getClient() {
        return client;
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

        AliyunMnsClient.ReceivedMessage msg = client.receiveMessage(queue, waitSeconds);

        if (msg == null) {
            return null;
        }

        JobPayload payload = deserializePayload(msg.body());
        return new AliyunMnsJob(this, queue, getConnectionName(),
                msg.messageId(), msg.receiptHandle(), msg.body(), payload, msg.dequeueCount());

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

        if (ownsClient) {
            client.close();
        }

    }
}
