package io.github.cevin.jqueue.cloudflare;

import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JobSerializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Pure Java Cloudflare Queues driver.
 * Translates JQueue operations to Cloudflare Queues REST API v4.
 * Supports mapping logical queue names to Cloudflare queue IDs via {@code queueIds} or using the queue name as ID directly.
 */
public class CloudflareQueue extends AbstractQueue {

    private boolean ownsClient;

    void setOwnsClient(boolean ownsClient) {
        this.ownsClient = ownsClient;
    }

    private final CloudflareQueueClient client;
    private final Duration visibilityTimeout;
    private final Map<String, String> queueIds;
    private final int pullBatchSize;
    private final ReentrantLock pollLock = new ReentrantLock();
    private final Map<String, BlockingQueue<CloudflareQueueClient.PulledMessage>> buffers = new ConcurrentHashMap<>();

    public CloudflareQueue(String connectionName,
                           String defaultQueue,
                           Duration visibilityTimeout,
                           JobSerializer serializer,
                           CloudflareQueueClient client,
                           Map<String, String> queueIds) {
        this(connectionName, defaultQueue, visibilityTimeout, serializer, client, queueIds, 1);
    }

    public CloudflareQueue(String connectionName,
                           String defaultQueue,
                           Duration visibilityTimeout,
                           JobSerializer serializer,
                           CloudflareQueueClient client,
                           Map<String, String> queueIds,
                           int pullBatchSize) {

        super(connectionName, defaultQueue, serializer);
        this.client = Objects.requireNonNull(client, "client must not be null");
        this.visibilityTimeout = (visibilityTimeout == null || visibilityTimeout.isNegative() || visibilityTimeout.isZero())
                ? Duration.ofSeconds(30) : visibilityTimeout;
        this.queueIds = queueIds == null ? Map.of() : Map.copyOf(queueIds);
        this.pullBatchSize = Math.max(1, Math.min(CloudflareQueueClient.MAX_PULL_BATCH_SIZE, pullBatchSize));

    }

    public CloudflareQueueClient getClient() {
        return client;
    }

    public int getPullBatchSize() {
        return pullBatchSize;
    }

    protected String resolveQueueId(String queue) {

        String name = resolveQueue(queue);
        return queueIds.getOrDefault(name, name);

    }

    @Override
    protected String doPush(String queue, JobPayload payload) {

        String id = client.sendMessage(resolveQueueId(queue), serializePayload(payload), 0);
        return id != null ? id : payload.getId();

    }

    @Override
    public String pushRaw(String queue, String rawPayload) {

        String id = client.sendMessage(resolveQueueId(queue), rawPayload, 0);
        return id != null ? id : deserializePayload(rawPayload).getId();

    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {

        int delaySeconds = CloudflareQueueClient.normalizeDelaySeconds(delay);
        String id = client.sendMessage(resolveQueueId(queue), serializePayload(payload), delaySeconds);
        return id != null ? id : payload.getId();

    }

    @Override
    public void bulk(String queue, List<JobPayload> payloads) {

        if (payloads == null || payloads.isEmpty()) {
            return;
        }

        String target = resolveQueue(queue);
        List<String> bodies = new ArrayList<>(payloads.size());

        for (JobPayload payload : payloads) {
            JobPayload prepared = preparePayload(target, payload, Duration.ZERO);
            bodies.add(serializePayload(prepared));
        }

        client.sendBatch(resolveQueueId(target), bodies);

    }

    @Override
    protected Job doPop(String queue) {

        String queueId = resolveQueueId(queue);
        CloudflareQueueClient.PulledMessage msg = pullNextMessage(queueId);

        if (msg == null) {
            return null;
        }

        JobPayload payload = deserializePayload(msg.body());
        return new CloudflareJob(this, queue, queueId, getConnectionName(),
                msg.id(), msg.leaseId(), msg.body(), payload, msg.attempts());

    }

    private CloudflareQueueClient.PulledMessage pullNextMessage(String queueId) {

        if (pullBatchSize <= 1) {
            return client.pullOne(queueId, visibilityTimeout);
        }

        BlockingQueue<CloudflareQueueClient.PulledMessage> buffer =
                buffers.computeIfAbsent(queueId, k -> new LinkedBlockingQueue<>());
        CloudflareQueueClient.PulledMessage msg = buffer.poll();

        if (msg != null) {
            return msg;
        }

        pollLock.lock();

        try {

            msg = buffer.poll();

            if (msg == null) {
                List<CloudflareQueueClient.PulledMessage> batch =
                        client.pullBatch(queueId, visibilityTimeout, pullBatchSize);

                if (batch != null) {
                    for (CloudflareQueueClient.PulledMessage item : batch) {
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

    protected void ackMessage(String queueId, String leaseId) {
        client.ack(queueId, leaseId);
    }

    protected void retryMessage(String queueId, String leaseId, Duration delay) {
        client.retry(queueId, leaseId, delay);
    }

    @Override
    public long size(String queue) {
        return client.getBacklogCount(resolveQueueId(queue));
    }

    @Override
    public void close() {

        buffers.clear();
        if (ownsClient) {
            client.close();
        }

    }
}
