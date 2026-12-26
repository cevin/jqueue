package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.time.Duration;

/**
 * Job wrapper for {@link KafkaQueue}.
 * Manual {@code delete()} commits the record offset, while {@code release(delay)}
 * re-enqueues the payload with an incremented {@code x-jqueue-attempts} header
 * (routing delayed retries through the configured {@code DelayedJobStore}).
 */
public class KafkaJob extends AbstractJob {

    private final KafkaQueue kafkaQueue;
    private final ConsumerRecord<String, String> record;
    private final int attempts;

    public KafkaJob(KafkaQueue kafkaQueue,
                    String queue,
                    String connectionName,
                    ConsumerRecord<String, String> record,
                    String rawBody,
                    JobPayload payload,
                    int attempts) {

        super(record.topic() + ":" + record.partition() + ":" + record.offset(),
                queue, connectionName, rawBody, payload);
        this.kafkaQueue = kafkaQueue;
        this.record = record;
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
        kafkaQueue.commitRecord(record);
    }

    @Override
    protected void doRelease(Duration delay) {

        kafkaQueue.releaseRecord(getQueue(), record, getRawBody(), attempts, delay);
        kafkaQueue.commitRecord(record);

    }

    @Override
    protected void doFail(Throwable exception) {
        kafkaQueue.commitRecord(record);
    }
}
