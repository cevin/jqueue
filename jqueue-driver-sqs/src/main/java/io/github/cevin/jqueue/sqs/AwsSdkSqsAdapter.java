package io.github.cevin.jqueue.sqs;

import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesResponse;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * {@link SqsOperations} adapter backed by the official AWS SDK v2 {@link SqsClient}.
 */
public class AwsSdkSqsAdapter implements SqsOperations {

    private final SqsClient sqsClient;
    private final boolean ownsClient;

    public AwsSdkSqsAdapter(SqsClient sqsClient, boolean ownsClient) {

        this.sqsClient = Objects.requireNonNull(sqsClient, "sqsClient must not be null");
        this.ownsClient = ownsClient;

    }

    public SqsClient getSqsClient() {
        return sqsClient;
    }

    @Override
    public String getQueueUrl(String queueName) {
        return sqsClient.getQueueUrl(GetQueueUrlRequest.builder().queueName(queueName).build()).queueUrl();
    }

    @Override
    public String sendMessage(String queueUrl, String messageBody, int delaySeconds) {

        SendMessageRequest.Builder builder = SendMessageRequest.builder()
                .queueUrl(queueUrl)
                .messageBody(messageBody);

        if (delaySeconds > 0) {
            builder.delaySeconds(delaySeconds);
        }

        SendMessageResponse response = sqsClient.sendMessage(builder.build());
        return response.messageId();

    }

    @Override
    public ReceivedMessage receiveOne(String queueUrl, int waitTimeSeconds) {

        List<ReceivedMessage> batch = receiveBatch(queueUrl, waitTimeSeconds, 1);
        return batch.isEmpty() ? null : batch.get(0);

    }

    @Override
    public List<ReceivedMessage> receiveBatch(String queueUrl, int waitTimeSeconds, int maxMessages) {

        int clampedBatch = Math.max(1, Math.min(MAX_RECEIVE_BATCH_SIZE, maxMessages));
        ReceiveMessageResponse response = sqsClient.receiveMessage(ReceiveMessageRequest.builder()
                .queueUrl(queueUrl)
                .maxNumberOfMessages(clampedBatch)
                .waitTimeSeconds(waitTimeSeconds)
                .messageSystemAttributeNames(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT)
                .build());

        if (response == null || !response.hasMessages() || response.messages().isEmpty()) {
            return List.of();
        }

        List<ReceivedMessage> received = new ArrayList<>(response.messages().size());

        for (Message msg : response.messages()) {
            received.add(toReceivedMessage(msg));
        }

        return received;

    }

    private ReceivedMessage toReceivedMessage(Message msg) {

        int attempts = 1;
        String count = msg.attributes().get(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT);

        if (count != null && !count.isBlank()) {
            try {
                attempts = Math.max(1, Integer.parseInt(count.trim()));
            } catch (NumberFormatException ignored) {
            }
        }

        return new ReceivedMessage(msg.messageId(), msg.receiptHandle(), msg.body(), attempts);

    }

    @Override
    public void deleteMessage(String queueUrl, String receiptHandle) {

        sqsClient.deleteMessage(DeleteMessageRequest.builder()
                .queueUrl(queueUrl)
                .receiptHandle(receiptHandle)
                .build());

    }

    @Override
    public void changeMessageVisibility(String queueUrl, String receiptHandle, Duration visibilityTimeout) {

        int seconds = (int) Math.min(43200L, Math.max(0L, visibilityTimeout.toSeconds()));
        sqsClient.changeMessageVisibility(ChangeMessageVisibilityRequest.builder()
                .queueUrl(queueUrl)
                .receiptHandle(receiptHandle)
                .visibilityTimeout(seconds)
                .build());

    }

    @Override
    public long getQueueSize(String queueUrl) {

        GetQueueAttributesResponse response = sqsClient.getQueueAttributes(GetQueueAttributesRequest.builder()
                .queueUrl(queueUrl)
                .attributeNames(
                        QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES,
                        QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_DELAYED,
                        QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_NOT_VISIBLE
                )
                .build());
        Map<QueueAttributeName, String> attrs = response.attributes();
        return parseLong(attrs.get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES))
                + parseLong(attrs.get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_DELAYED))
                + parseLong(attrs.get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_NOT_VISIBLE));

    }

    private static long parseLong(String value) {

        if (value == null || value.isBlank()) {
            return 0L;
        }

        return Long.parseLong(value.trim());

    }

    @Override
    public void close() {

        if (ownsClient) {
            sqsClient.close();
        }

    }
}
