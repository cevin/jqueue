package io.github.cevin.jqueue.cloudflare;

import java.time.Duration;
import java.util.List;

/**
 * Transport contract for Cloudflare Queues REST API v4.
 * Implement to swap in OkHttp or another custom HTTP client.
 */
public interface CloudflareQueueClient extends AutoCloseable {

    int MAX_DELAY_SECONDS = 43200; // 12 hours Cloudflare limit
    int MAX_PULL_BATCH_SIZE = 100; // Cloudflare HTTP pull API max batch_size

    /**
     * Normalizes a delay duration to Cloudflare's supported integer second range
     * ({@code 0} for immediate, rounding positive sub-second delays up to {@code 1},
     * and clamping at {@link #MAX_DELAY_SECONDS}).
     */
    static int normalizeDelaySeconds(Duration delay) {

        if (delay == null || delay.isZero() || delay.isNegative()) {
            return 0;
        }

        long seconds = delay.toSeconds();
        return seconds == 0L ? 1 : (int) Math.min(MAX_DELAY_SECONDS, seconds);

    }

    record PulledMessage(String id, String leaseId, String body, int attempts, long timestampMs) {
    }

    String sendMessage(String queueId, String body, int delaySeconds);

    void sendBatch(String queueId, List<String> bodies);

    PulledMessage pullOne(String queueId, Duration visibilityTimeout);

    /**
     * Pulls up to {@code batchSize} messages in a single HTTP request (clamped to {@link #MAX_PULL_BATCH_SIZE}).
     * Defaults to delegating to {@link #pullOne(String, Duration)} for backward compatibility.
     */
    default List<PulledMessage> pullBatch(String queueId, Duration visibilityTimeout, int batchSize) {

        PulledMessage msg = pullOne(queueId, visibilityTimeout);
        return msg == null ? List.of() : List.of(msg);

    }

    void ack(String queueId, String leaseId);

    void retry(String queueId, String leaseId, Duration delay);

    /**
     * Returns the last known approximate backlog count reported by Cloudflare API
     * response metrics ({@code message_backlog_count} or {@code metadata.metrics.backlog_count}),
     * or {@code -1L} when no metrics have been observed yet.
     */
    default long getBacklogCount(String queueId) {
        return -1L;
    }

    @Override
    default void close() {
        // Default no-op
    }
}
