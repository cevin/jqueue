package io.github.cevin.jqueue.mns;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;

/**
 * Job wrapper representing a received Aliyun MNS message.
 */
public class AliyunMnsJob extends AbstractJob {

    private final AliyunMnsQueue mnsQueue;
    private final String receiptHandle;
    private final int attempts;

    public AliyunMnsJob(AliyunMnsQueue mnsQueue,
                        String queue,
                        String connectionName,
                        String messageId,
                        String receiptHandle,
                        String rawBody,
                        JobPayload payload,
                        int attempts) {

        super(messageId != null && !messageId.isBlank() ? messageId : payload.getId(),
                queue, connectionName, rawBody, payload);
        this.mnsQueue = mnsQueue;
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
        mnsQueue.deleteMessage(getQueue(), receiptHandle);
    }

    @Override
    protected void doRelease(Duration delay) {
        mnsQueue.releaseMessage(getQueue(), receiptHandle, delay);
    }
}
