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

/**
 * Pure Java Cloudflare Queues driver.
 * Translates JQueue operations to Cloudflare Queues REST API v4.
 * Supports mapping logical queue names to Cloudflare queue IDs via {@code queueIds} or using the queue name as ID directly.
 */
public class CloudflareQueue extends AbstractQueue {

    private static final int MAX_DELAY_SECONDS = 43200; // 12 hours Cloudflare limit

    private final CloudflareQueueClient client;
    private final Duration visibilityTimeout;
    private final Map<String, String> queueIds;

    public CloudflareQueue(String connectionName,
                           String defaultQueue,
                           Duration visibilityTimeout,
                           JobSerializer serializer,
                           CloudflareQueueClient client,
                           Map<String, String> queueIds) {

        super(connectionName, defaultQueue, serializer);
        this.client = Objects.requireNonNull(client, "client must not be null");
        this.visibilityTimeout = (visibilityTimeout == null || visibilityTimeout.isNegative() || visibilityTimeout.isZero())
                ? Duration.ofSeconds(30) : visibilityTimeout;
        this.queueIds = queueIds == null ? Map.of() : Map.copyOf(queueIds);

    }

    public CloudflareQueueClient getClient() {
        return client;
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

        int delaySeconds = (int) Math.min(MAX_DELAY_SECONDS, Math.max(0L, delay.toSeconds()));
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
        CloudflareQueueClient.PulledMessage msg = client.pullOne(queueId, visibilityTimeout);

        if (msg == null) {
            return null;
        }

        JobPayload payload = deserializePayload(msg.body());
        return new CloudflareJob(this, queue, queueId, getConnectionName(),
                msg.id(), msg.leaseId(), msg.body(), payload, msg.attempts());

    }

    protected void ackMessage(String queueId, String leaseId) {
        client.ack(queueId, leaseId);
    }

    protected void retryMessage(String queueId, String leaseId, Duration delay) {
        client.retry(queueId, leaseId, delay);
    }

    @Override
    public long size(String queue) {
        // Cloudflare Queues REST API does not expose an approximate queue depth counter
        return -1L;

    }

    @Override
    public void close() {
        client.close();
    }
}
