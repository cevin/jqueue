package io.github.cevin.jqueue.rocketmq;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;
import org.apache.rocketmq.common.message.MessageExt;

import java.time.Duration;

/**
 * RocketMQ job instance.
 */
public class RocketMqJob extends AbstractJob {

    private final RocketMqQueue rocketQueue;
    private final MessageExt message;
    private final int attempts;

    public RocketMqJob(RocketMqQueue rocketQueue,
                       String queue,
                       String connectionName,
                       MessageExt message,
                       String rawBody,
                       JobPayload payload,
                       int attempts) {

        super(message.getMsgId() != null ? message.getMsgId() : payload.getId(),
                queue, connectionName, rawBody, payload);
        this.rocketQueue = rocketQueue;
        this.message = message;
        this.attempts = Math.max(1, attempts);

    }

    public MessageExt getMessage() {
        return message;
    }

    @Override
    public int attempts() {
        return attempts;
    }

    @Override
    protected void doDelete() {
        // Message offset is committed upon successful pop/ack handling in the consumer buffer
        rocketQueue.ackMessage(getQueue(), message);

    }

    @Override
    protected void doRelease(Duration delay) {
        rocketQueue.releaseMessage(getQueue(), getRawBody(), attempts, delay);
    }
}
