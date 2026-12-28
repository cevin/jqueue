package io.github.cevin.jqueue.sqs;

import java.time.Duration;
import java.util.List;

/**
 * Minimal SQS transport contract so {@link SqsQueue} can run on either
 * the built-in zero-dependency {@link SimpleSqsHttpClient} (JDK HttpClient + SigV4)
 * or the full AWS SDK {@link AwsSdkSqsAdapter}.
 */
public interface SqsOperations extends AutoCloseable {

    int MAX_RECEIVE_BATCH_SIZE = 10; // AWS SQS ReceiveMessage MaxNumberOfMessages limit

    record ReceivedMessage(String messageId, String receiptHandle, String body, int approximateReceiveCount) {
    }

    String getQueueUrl(String queueName);

    String sendMessage(String queueUrl, String messageBody, int delaySeconds);

    ReceivedMessage receiveOne(String queueUrl, int waitTimeSeconds);

    /**
     * Receives up to {@code maxMessages} messages in a single request (clamped to {@link #MAX_RECEIVE_BATCH_SIZE}).
     * Defaults to delegating to {@link #receiveOne(String, int)} for backward compatibility.
     */
    default List<ReceivedMessage> receiveBatch(String queueUrl, int waitTimeSeconds, int maxMessages) {

        ReceivedMessage msg = receiveOne(queueUrl, waitTimeSeconds);
        return msg == null ? List.of() : List.of(msg);

    }

    void deleteMessage(String queueUrl, String receiptHandle);

    void changeMessageVisibility(String queueUrl, String receiptHandle, Duration visibilityTimeout);

    long getQueueSize(String queueUrl);

    @Override
    default void close() {
        // Default no-op
    }
}
