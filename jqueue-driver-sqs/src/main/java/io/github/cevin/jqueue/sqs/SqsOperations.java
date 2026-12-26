package io.github.cevin.jqueue.sqs;

import java.time.Duration;

/**
 * Minimal SQS transport contract so {@link SqsQueue} can run on either
 * the built-in zero-dependency {@link SimpleSqsHttpClient} (JDK HttpClient + SigV4)
 * or the full AWS SDK {@link AwsSdkSqsAdapter}.
 */
public interface SqsOperations extends AutoCloseable {

    record ReceivedMessage(String messageId, String receiptHandle, String body, int approximateReceiveCount) {
    }

    String getQueueUrl(String queueName);

    String sendMessage(String queueUrl, String messageBody, int delaySeconds);

    ReceivedMessage receiveOne(String queueUrl, int waitTimeSeconds);

    void deleteMessage(String queueUrl, String receiptHandle);

    void changeMessageVisibility(String queueUrl, String receiptHandle, Duration visibilityTimeout);

    long getQueueSize(String queueUrl);

    @Override
    default void close() {

        // Default no-op
    }
}
