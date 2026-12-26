package io.github.cevin.jqueue.sqs;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;

/**
 * AWS SQS job representation mirroring Laravel's SqsJob.
 */
public class SqsJob extends AbstractJob {

    private final SqsQueue sqsQueue;
    private final String queueUrl;
    private final String receiptHandle;
    private final int attempts;

    public SqsJob(SqsQueue sqsQueue,
                  String queue,
                  String queueUrl,
                  String connectionName,
                  String messageId,
                  String receiptHandle,
                  String rawBody,
                  JobPayload payload,
                  int attempts) {

        super(messageId != null ? messageId : payload.getId(), queue, connectionName, rawBody, payload);
        this.sqsQueue = sqsQueue;
        this.queueUrl = queueUrl;
        this.receiptHandle = receiptHandle;
        this.attempts = Math.max(1, attempts);

    }

    public String getReceiptHandle() {
        return receiptHandle;
    }

    @Override
    public int attempts() {
        return attempts;
    }

    @Override
    protected void doDelete() {
        sqsQueue.deleteMessage(queueUrl, receiptHandle);
    }

    @Override
    protected void doRelease(Duration delay) {
        sqsQueue.releaseMessage(queueUrl, receiptHandle, delay);
    }
}
