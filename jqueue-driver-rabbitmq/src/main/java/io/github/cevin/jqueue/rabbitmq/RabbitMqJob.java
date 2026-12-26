package io.github.cevin.jqueue.rabbitmq;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;

/**
 * RabbitMQ job instance backed by AMQP manual ack/republish semantics.
 */
public class RabbitMqJob extends AbstractJob {

    private final RabbitMqQueue rabbitQueue;
    private final long deliveryTag;
    private final int attempts;

    public RabbitMqJob(RabbitMqQueue rabbitQueue,
                       String queue,
                       String connectionName,
                       long deliveryTag,
                       String rawBody,
                       JobPayload payload,
                       int attempts) {

        super(payload.getId(), queue, connectionName, rawBody, payload);
        this.rabbitQueue = rabbitQueue;
        this.deliveryTag = deliveryTag;
        this.attempts = attempts;

    }

    public long getDeliveryTag() {
        return deliveryTag;
    }

    @Override
    public int attempts() {
        return attempts;
    }

    @Override
    protected void doDelete() {
        rabbitQueue.ack(deliveryTag);
    }

    @Override
    protected void doRelease(Duration delay) {
        rabbitQueue.releaseMessage(getQueue(), deliveryTag, getRawBody(), attempts, delay);
    }
}
