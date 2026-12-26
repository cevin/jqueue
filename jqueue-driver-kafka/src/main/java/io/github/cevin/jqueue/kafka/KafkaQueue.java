package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.delay.DelayedJobStore;
import io.github.cevin.jqueue.core.event.QueueLogEvent;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Pure Java Apache Kafka queue driver backed by {@link KafkaProducer} and {@link KafkaConsumer}.
 * <p>
 * Delayed jobs are delegated explicitly to a pluggable {@link DelayedJobStore}
 * (such as {@code RedisDelayedJobStore}, {@code DatabaseDelayedJobStore}, or a custom user adapter).
 * On each {@link #pop(String)} past {@code delayPollIntervalMillis}, due payloads are atomically
 * claimed and forwarded back to the main Kafka topic.
 */
public class KafkaQueue extends AbstractQueue {

    public static final String ATTEMPTS_HEADER = "x-jqueue-attempts";

    // Client bindings & optional manager for unified log routing
    private final QueueManager queueManager;
    private final KafkaProducer<String, String> producer;
    private final KafkaConsumer<String, String> consumer;
    private final boolean ownsClient;

    // Polling & delayed-job forwarding configuration
    private final long pollTimeoutMillis;
    private final DelayedJobStore delayedJobStore;
    private final long delayPollIntervalMillis;
    private final int delayPollBatchSize;

    // Runtime state guarded with ReentrantLock (virtual-thread friendly)
    private final Set<String> subscribedTopics = ConcurrentHashMap.newKeySet();
    private final Map<String, BlockingQueue<ConsumerRecord<String, String>>> buffers = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> lastDelayPollMillis = new ConcurrentHashMap<>();
    private final ReentrantLock pollLock = new ReentrantLock();

    public KafkaQueue(String connectionName,
                      String defaultQueue,
                      JobSerializer serializer,
                      KafkaProducer<String, String> producer,
                      KafkaConsumer<String, String> consumer,
                      boolean ownsClient,
                      long pollTimeoutMillis,
                      DelayedJobStore delayedJobStore,
                      long delayPollIntervalMillis,
                      int delayPollBatchSize) {
        this(null, connectionName, defaultQueue, serializer, producer, consumer, ownsClient,
                pollTimeoutMillis, delayedJobStore, delayPollIntervalMillis, delayPollBatchSize);
    }

    public KafkaQueue(QueueManager queueManager,
                      String connectionName,
                      String defaultQueue,
                      JobSerializer serializer,
                      KafkaProducer<String, String> producer,
                      KafkaConsumer<String, String> consumer,
                      boolean ownsClient,
                      long pollTimeoutMillis,
                      DelayedJobStore delayedJobStore,
                      long delayPollIntervalMillis,
                      int delayPollBatchSize) {

        super(connectionName, defaultQueue, serializer);
        this.queueManager = queueManager;
        this.producer = Objects.requireNonNull(producer, "producer must not be null");
        this.consumer = Objects.requireNonNull(consumer, "consumer must not be null");
        this.ownsClient = ownsClient;
        this.pollTimeoutMillis = Math.max(20L, pollTimeoutMillis);
        this.delayedJobStore = delayedJobStore;
        this.delayPollIntervalMillis = Math.max(0L, delayPollIntervalMillis);
        this.delayPollBatchSize = Math.max(1, delayPollBatchSize);

    }

    public DelayedJobStore getDelayedJobStore() {
        return delayedJobStore;
    }

    public long getDelayPollIntervalMillis() {
        return delayPollIntervalMillis;
    }

    public int getDelayPollBatchSize() {
        return delayPollBatchSize;
    }

    public long getPollTimeoutMillis() {
        return pollTimeoutMillis;
    }

    @Override
    protected String doPush(String queue, JobPayload payload) {
        return sendRecord(queue, serializePayload(payload), 1);
    }

    @Override
    public String pushRaw(String queue, String rawPayload) {
        return sendRecord(resolveQueue(queue), rawPayload, 1);
    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {

        DelayedJobStore store = requireDelayedJobStore();
        long availableAtSec = Instant.now().plus(delay).getEpochSecond();
        String raw = serializePayload(payload);
        String id = store.store(queue, raw, availableAtSec);
        return (id == null || id.isEmpty()) ? payload.getId() : id;

    }

    protected DelayedJobStore requireDelayedJobStore() {

        if (delayedJobStore == null) {
            throw new QueueException(
                    "Kafka delayed jobs require an explicit 'delayedStore' (DelayedJobStore) configuration"
            );
        }

        return delayedJobStore;

    }

    protected String sendRecord(String topic, String rawPayload, int attempts) {

        ProducerRecord<String, String> record = new ProducerRecord<>(topic, rawPayload);
        record.headers().add(ATTEMPTS_HEADER, String.valueOf(attempts).getBytes(StandardCharsets.UTF_8));

        try {

            RecordMetadata meta = producer.send(record).get();
            return meta != null ? meta.topic() + ":" + meta.partition() + ":" + meta.offset() : "";

        } catch (Exception e) {
            throw new QueueException("Failed to send message to Kafka topic: " + topic, e);
        }

    }

    /**
     * Claims due payloads from {@link DelayedJobStore} when {@code delayPollIntervalMillis}
     * has elapsed and forwards them back into the main Kafka topic.
     * If forwarding fails, the payload is re-stored so it is not lost.
     */
    public int forwardDueDelayedJobs(String queue) {

        if (delayedJobStore == null) {
            return 0;
        }

        String targetQueue = resolveQueue(queue);
        long nowMillis = Instant.now().toEpochMilli();

        if (!shouldPollDelayed(targetQueue, nowMillis)) {
            return 0;
        }

        long nowSec = nowMillis / 1000L;
        List<String> due = delayedJobStore.claimDue(targetQueue, nowSec, delayPollBatchSize);

        if (due == null || due.isEmpty()) {
            return 0;
        }

        int forwarded = 0;

        for (String rawPayload : due) {
            try {

                sendRecord(targetQueue, rawPayload, 1);
                forwarded++;

            } catch (Throwable ex) {
                requeueDelayedSafely(targetQueue, rawPayload, nowSec, ex);
            }
        }

        return forwarded;

    }

    protected boolean shouldPollDelayed(String queue, long nowMillis) {

        if (delayPollIntervalMillis <= 0L) {
            return true;
        }

        AtomicLong tracker = lastDelayPollMillis.computeIfAbsent(queue, k -> new AtomicLong(0L));
        long prev = tracker.get();

        if (nowMillis - prev < delayPollIntervalMillis) {
            return false;
        }

        return tracker.compareAndSet(prev, nowMillis);

    }

    private void requeueDelayedSafely(String queue, String rawPayload, long availableAtSec, Throwable forwardEx) {

        if (queueManager != null) {
            queueManager.emitLog(new QueueLogEvent(
                    QueueLogEvent.Level.WARN,
                    QueueLogEvent.Category.DELAY_FORWARD_ERROR,
                    getConnectionName(),
                    queue,
                    null,
                    null,
                    null,
                    0,
                    "Failed to forward due delayed job to Kafka topic '" + queue + "', re-storing: " + forwardEx.getMessage(),
                    forwardEx,
                    true
            ));
        }

        try {
            delayedJobStore.store(queue, rawPayload, availableAtSec + 1L);
        } catch (Throwable restoreEx) {
            if (queueManager != null) {
                queueManager.emitLog(new QueueLogEvent(
                        QueueLogEvent.Level.ERROR,
                        QueueLogEvent.Category.DELAY_FORWARD_ERROR,
                        getConnectionName(),
                        queue,
                        null,
                        null,
                        null,
                        0,
                        "Failed to re-store delayed job after Kafka forwarding error: " + restoreEx.getMessage(),
                        restoreEx,
                        true
                ));
            }
        }

    }

    @Override
    protected Job doPop(String queue) {

        forwardDueDelayedJobs(queue);

        BlockingQueue<ConsumerRecord<String, String>> buffer =
                buffers.computeIfAbsent(queue, k -> new LinkedBlockingQueue<>());
        ConsumerRecord<String, String> record = buffer.poll();

        if (record == null) {
            pollLock.lock();

            try {

                ensureSubscribed(queue);
                record = buffer.poll();

                if (record == null) {
                    ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(pollTimeoutMillis));

                    if (polled != null && !polled.isEmpty()) {
                        for (ConsumerRecord<String, String> item : polled) {
                            buffers.computeIfAbsent(item.topic(), k -> new LinkedBlockingQueue<>()).offer(item);
                        }
                    }

                    record = buffer.poll();
                }

            } finally {
                pollLock.unlock();
            }
        }

        if (record == null) {
            return null;
        }

        String raw = record.value();
        JobPayload payload = deserializePayload(raw);
        int attempts = extractAttempts(record);
        return new KafkaJob(this, queue, getConnectionName(), record, raw, payload, attempts);

    }

    protected int extractAttempts(ConsumerRecord<String, String> record) {

        Header header = record.headers().lastHeader(ATTEMPTS_HEADER);

        if (header != null && header.value() != null) {
            try {
                return Math.max(1, Integer.parseInt(new String(header.value(), StandardCharsets.UTF_8).trim()));
            } catch (NumberFormatException ignored) {
            }
        }

        return 1;

    }

    protected void ensureSubscribed(String topic) {

        if (subscribedTopics.add(topic)) {
            consumer.subscribe(subscribedTopics);
        }

    }

    protected void commitRecord(ConsumerRecord<String, String> record) {

        pollLock.lock();

        try {

            TopicPartition tp = new TopicPartition(record.topic(), record.partition());
            OffsetAndMetadata offset = new OffsetAndMetadata(record.offset() + 1L);
            consumer.commitSync(Collections.singletonMap(tp, offset));

        } finally {
            pollLock.unlock();
        }

    }

    protected void releaseRecord(String queue,
                                 ConsumerRecord<String, String> record,
                                 String rawBody,
                                 int currentAttempts,
                                 Duration delay) {

        if (delay != null && !delay.isZero() && !delay.isNegative() && delayedJobStore != null) {
            long availableAtSec = Instant.now().plus(delay).getEpochSecond();
            delayedJobStore.store(queue, rawBody, availableAtSec);
            return;
        }

        sendRecord(queue, rawBody, currentAttempts + 1);

    }

    @Override
    public long size(String queue) {

        String target = resolveQueue(queue);
        BlockingQueue<ConsumerRecord<String, String>> buffer = buffers.get(target);
        long buffered = buffer == null ? 0L : buffer.size();
        long delayed = delayedJobStore == null ? 0L : delayedJobStore.count(target);
        return buffered + delayed;

    }

    @Override
    public void close() {

        if (delayedJobStore != null) {
            try {
                delayedJobStore.close();
            } catch (Exception ex) {
                if (queueManager != null) {
                    queueManager.emitLog(QueueLogEvent.ofWorker(
                            QueueLogEvent.Level.WARN,
                            QueueLogEvent.Category.SHUTDOWN_ERROR,
                            getConnectionName(),
                            getDefaultQueue(),
                            "Error while closing Kafka DelayedJobStore: " + ex.getMessage(),
                            ex
                    ));
                }
            }
        }

        if (ownsClient) {
            consumer.close();
            producer.close();
        }

    }
}
