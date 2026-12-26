package io.github.cevin.jqueue.mns;

import java.time.Duration;

/**
 * Transport contract for Aliyun Message Service (MNS) queues.
 * Defaults to zero-SDK {@link JdkAliyunMnsClient}; implement to swap in the official
 * Aliyun MNS SDK or a custom HTTP client.
 */
public interface AliyunMnsClient extends AutoCloseable {

    /** Aliyun MNS SendMessage delay limit: 7 days (604800 seconds). */
    int MAX_DELAY_SECONDS = 604800;

    /** Aliyun MNS ChangeMessageVisibility timeout limit: 12 hours (43200 seconds). */
    int MAX_VISIBILITY_TIMEOUT_SECONDS = 43200;

    static int normalizeDelaySeconds(Duration delay) {

        if (delay == null || delay.isZero() || delay.isNegative()) {
            return 0;
        }

        long seconds = delay.toSeconds();
        return seconds == 0L ? 1 : (int) Math.min(MAX_DELAY_SECONDS, seconds);

    }

    static int normalizeVisibilitySeconds(Duration delay) {

        if (delay == null || delay.isZero() || delay.isNegative()) {
            return 1;
        }

        long seconds = delay.toSeconds();
        return seconds == 0L ? 1 : (int) Math.min(MAX_VISIBILITY_TIMEOUT_SECONDS, seconds);

    }

    record ReceivedMessage(String messageId, String receiptHandle, String body, int dequeueCount) {
    }

    String sendMessage(String queue, String body, int delaySeconds, int priority);

    ReceivedMessage receiveMessage(String queue, int waitSeconds);

    void deleteMessage(String queue, String receiptHandle);

    void changeMessageVisibility(String queue, String receiptHandle, int visibilityTimeoutSeconds);

    long getQueueSize(String queue);

    @Override
    default void close() {
        // Default no-op
    }
}
