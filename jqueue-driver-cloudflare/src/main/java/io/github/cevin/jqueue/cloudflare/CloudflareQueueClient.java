package io.github.cevin.jqueue.cloudflare;

import java.time.Duration;
import java.util.List;

/**
 * Transport contract for Cloudflare Queues REST API v4.
 * Implement to swap in OkHttp or another custom HTTP client.
 */
public interface CloudflareQueueClient extends AutoCloseable {

    record PulledMessage(String id, String leaseId, String body, int attempts, long timestampMs) {
    }

    String sendMessage(String queueId, String body, int delaySeconds);

    void sendBatch(String queueId, List<String> bodies);

    PulledMessage pullOne(String queueId, Duration visibilityTimeout);

    void ack(String queueId, String leaseId);

    void retry(String queueId, String leaseId, Duration delay);

    @Override
    default void close() {

        // Default no-op
    }
}
