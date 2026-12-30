package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.kafka.KafkaConsumerAdapter.Delivery;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.time.Duration;

/**
 * Job wrapper for {@link KafkaQueue}.
 * Manual {@code delete()} completes this delivery and advances the contiguous committed prefix.
 * {@code release(delay)}
 * re-enqueues the payload with an incremented {@code x-jqueue-attempts} header
 * (routing delayed retries through the configured {@code DelayedJobStore}).
 */
public class KafkaJob extends AbstractJob {

    private final KafkaQueue kafkaQueue;
    private final ConsumerRecord<String, String> record;
    private final int attempts;
    private final Delivery delivery;

    public KafkaJob(KafkaQueue kafkaQueue,
                    String queue,
                    String connectionName,
                    ConsumerRecord<String, String> record,
                    String rawBody,
                    JobPayload payload,
                    int attempts) {
        this(kafkaQueue, queue, connectionName, record, rawBody, payload, attempts, null);
    }

    KafkaJob(KafkaQueue kafkaQueue, String queue, String connectionName, ConsumerRecord<String, String> record,
             String rawBody, JobPayload payload, int attempts, Delivery delivery) {

        super(record.topic() + ":" + record.partition() + ":" + record.offset(),
                queue, connectionName, rawBody, payload);
        this.kafkaQueue = kafkaQueue;
        this.record = record;
        this.delivery = delivery;
        this.attempts = Math.max(1, attempts);

    }

    public ConsumerRecord<String, String> getRecord() {
        return record;
    }

    @Override
    public int attempts() {
        return attempts;
    }

    @Override
    protected void doDelete() {
        kafkaQueue.complete(delivery, record);
    }

    @Override
    protected void doRelease(Duration delay) {
        kafkaQueue.retryRecord(delivery, record, attempts, delay);
    }
}
