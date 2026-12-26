package io.github.cevin.jqueue.cloudflare;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;

/**
 * Job instance representing a pulled Cloudflare Queues message.
 */
public class CloudflareJob extends AbstractJob {

    private final CloudflareQueue cloudflareQueue;
    private final String queueId;
    private final String leaseId;
    private final int attempts;

    public CloudflareJob(CloudflareQueue cloudflareQueue,
                         String queue,
                         String queueId,
                         String connectionName,
                         String messageId,
                         String leaseId,
                         String rawBody,
                         JobPayload payload,
                         int attempts) {

        super(messageId != null && !messageId.isBlank() ? messageId : payload.getId(),
                queue, connectionName, rawBody, payload);
        this.cloudflareQueue = cloudflareQueue;
        this.queueId = queueId;
        this.leaseId = leaseId;
        this.attempts = Math.max(1, attempts);

    }

    public String getLeaseId() {
        return leaseId;
    }

    @Override
    public int attempts() {
        return attempts;
    }

    @Override
    protected void doDelete() {
        cloudflareQueue.ackMessage(queueId, leaseId);
    }

    @Override
    protected void doRelease(Duration delay) {
        cloudflareQueue.retryMessage(queueId, leaseId, delay);
    }
}
