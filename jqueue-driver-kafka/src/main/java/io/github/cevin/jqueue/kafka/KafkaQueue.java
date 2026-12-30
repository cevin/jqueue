package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.delay.DelayedJobStore;
import io.github.cevin.jqueue.core.event.QueueLogEvent;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import io.github.cevin.jqueue.kafka.KafkaConsumerAdapter.Delivery;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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
    public static final String ATTEMPTS_META = "_jqueue_attempts";

    // Client bindings & optional manager for unified log routing
    private final QueueManager queueManager;
    private final Producer<String, String> producer;
    private final Consumer<String, String> consumer;
    private final KafkaConsumerAdapter adapter;
    private final KafkaPartitionMode partitionMode;
    private final int maxInFlightPerPartition;
    private final boolean ownsClient;

    // Polling & delayed-job forwarding configuration
    private final long pollTimeoutMillis;
    private final DelayedJobStore delayedJobStore;
    private final boolean ownsDelayedStore;
    private final long delayPollIntervalMillis;
    private final int delayPollBatchSize;

    // Runtime state guarded with ReentrantLock (virtual-thread friendly)
    private final Set<String> subscribedTopics = ConcurrentHashMap.newKeySet();
    private final Map<String, AtomicLong> lastDelayPollMillis = new ConcurrentHashMap<>();
    // A waiting completion should not be starved by other workers immediately polling again.
    private final ReentrantLock pollLock = new ReentrantLock(true);

    public KafkaQueue(String connectionName,
                      String defaultQueue,
                      JobSerializer serializer,
                      Producer<String, String> producer,
                      Consumer<String, String> consumer,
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
                      Producer<String, String> producer,
                      Consumer<String, String> consumer,
                      boolean ownsClient,
                      long pollTimeoutMillis,
                      DelayedJobStore delayedJobStore,
                      long delayPollIntervalMillis,
                      int delayPollBatchSize) {
        this(queueManager, connectionName, defaultQueue, serializer, producer, consumer, ownsClient,
                pollTimeoutMillis, delayedJobStore, false, delayPollIntervalMillis, delayPollBatchSize);
    }

    public KafkaQueue(QueueManager queueManager,
                      String connectionName,
                      String defaultQueue,
                      JobSerializer serializer,
                      Producer<String, String> producer,
                      Consumer<String, String> consumer,
                      boolean ownsClient,
                      long pollTimeoutMillis,
                      DelayedJobStore delayedJobStore,
                      boolean ownsDelayedStore,
                      long delayPollIntervalMillis,
                      int delayPollBatchSize) {

        this(queueManager, connectionName, defaultQueue, serializer, producer, consumer, ownsClient,
                pollTimeoutMillis, delayedJobStore, ownsDelayedStore, delayPollIntervalMillis, delayPollBatchSize,
                KafkaPartitionMode.SERIAL, 1);

    }

    public KafkaQueue(QueueManager queueManager,
                      String connectionName,
                      String defaultQueue,
                      JobSerializer serializer,
                      Producer<String, String> producer,
                      Consumer<String, String> consumer,
                      boolean ownsClient,
                      long pollTimeoutMillis,
                      DelayedJobStore delayedJobStore,
                      boolean ownsDelayedStore,
                      long delayPollIntervalMillis,
                      int delayPollBatchSize,
                      KafkaPartitionMode partitionMode,
                      int maxInFlightPerPartition) {

        super(connectionName, defaultQueue, serializer);
        this.queueManager = queueManager;
        this.producer = Objects.requireNonNull(producer, "producer must not be null");
        this.consumer = Objects.requireNonNull(consumer, "consumer must not be null");
        this.partitionMode = Objects.requireNonNull(partitionMode, "partitionMode must not be null");

        if (maxInFlightPerPartition < 1) {
            throw new IllegalArgumentException("maxInFlightPerPartition must be positive");
        }

        this.maxInFlightPerPartition = partitionMode == KafkaPartitionMode.SERIAL ? 1 : maxInFlightPerPartition;
        this.adapter = new KafkaConsumerAdapter(consumer, this.maxInFlightPerPartition, this::logCommitFailure);
        this.ownsClient = ownsClient;
        this.pollTimeoutMillis = Math.max(20L, pollTimeoutMillis);
        this.delayedJobStore = delayedJobStore;
        this.ownsDelayedStore = ownsDelayedStore;
        this.delayPollIntervalMillis = Math.max(0L, delayPollIntervalMillis);
        this.delayPollBatchSize = Math.max(1, delayPollBatchSize);

    }

    public KafkaPartitionMode getPartitionMode() {
        return partitionMode;
    }

    public int getMaxInFlightPerPartition() {
        return maxInFlightPerPartition;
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
        List<String> due;

        try {
            due = delayedJobStore.claimDue(targetQueue, nowSec, delayPollBatchSize);
        } catch (Throwable ex) {
            if (queueManager != null) {
                queueManager.emitLog(QueueLogEvent.ofWorker(
                        QueueLogEvent.Level.WARN,
                        QueueLogEvent.Category.DELAY_FORWARD_ERROR,
                        getConnectionName(),
                        targetQueue,
                        "Failed to claim due delayed jobs from DelayedJobStore: " + ex.getMessage(),
                        ex
                ));
            }
            return 0;
        }

        if (due == null || due.isEmpty()) {
            return 0;
        }

        int forwarded = 0;

        for (String rawPayload : due) {
            try {

                int attempts = extractDelayedAttempts(rawPayload);
                sendRecord(targetQueue, rawPayload, attempts);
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

        String jobId = null;
        String traceId = null;

        try {
            JobPayload parsed = deserializePayload(rawPayload);
            jobId = parsed.getId();
            traceId = parsed.getTraceId();
        } catch (Throwable parseEx) {
            // Keep null jobId/traceId when raw payload cannot be parsed for logging
        }

        if (queueManager != null) {
            queueManager.emitLog(new QueueLogEvent(
                    QueueLogEvent.Level.WARN,
                    QueueLogEvent.Category.DELAY_FORWARD_ERROR,
                    getConnectionName(),
                    queue,
                    jobId,
                    null,
                    traceId,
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
                        jobId,
                        null,
                        traceId,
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

        Delivery delivery;
        pollLock.lock();

        try {

            ensureSubscribed(queue);
            delivery = adapter.poll(queue, Duration.ofMillis(pollTimeoutMillis));

        } finally {
            pollLock.unlock();
        }

        if (delivery == null) {
            return null;
        }

        try {

            ConsumerRecord<String, String> record = delivery.record();
            String raw = record.value();
            JobPayload payload = decodeDelivery(raw);
            return new KafkaJob(this, queue, getConnectionName(), record, raw, payload, extractAttempts(record), delivery);

        } catch (RuntimeException ex) {
            redeliver(delivery);
            throw ex;
        }

    }

    protected int extractAttempts(ConsumerRecord<String, String> record) {

        Header header = record.headers().lastHeader(ATTEMPTS_HEADER);

        if (header != null && header.value() != null) {
            String rawValue = new String(header.value(), StandardCharsets.UTF_8).trim();

            try {
                return Math.max(1, Integer.parseInt(rawValue));
            } catch (NumberFormatException ex) {
                if (queueManager != null) {
                    queueManager.emitLog(QueueLogEvent.ofWorker(
                            QueueLogEvent.Level.DEBUG,
                            QueueLogEvent.Category.WORKER_LOOP_ERROR,
                            getConnectionName(),
                            record.topic(),
                            "Invalid " + ATTEMPTS_HEADER + " header value '" + rawValue + "', defaulting to 1",
                            ex
                    ));
                }
            }
        }

        return 1;

    }

    protected int extractDelayedAttempts(String rawPayload) {

        try {

            JobPayload parsed = deserializePayload(rawPayload);
            String value = parsed.getMetadata().get(ATTEMPTS_META);

            if (value != null && !value.isBlank()) {
                return Math.max(1, Integer.parseInt(value.trim()));
            }

        } catch (Throwable ex) {
            if (queueManager != null) {
                queueManager.emitLog(QueueLogEvent.ofWorker(
                        QueueLogEvent.Level.DEBUG,
                        QueueLogEvent.Category.DELAY_FORWARD_ERROR,
                        getConnectionName(),
                        getDefaultQueue(),
                        "Could not read " + ATTEMPTS_META + " from delayed payload, defaulting to 1: " + ex.getMessage(),
                        ex
                ));
            }
        }

        return 1;

    }

    protected String stampDelayedAttempts(String rawBody, int nextAttempts) {

        try {

            JobPayload parsed = deserializePayload(rawBody);
            Map<String, String> meta = new LinkedHashMap<>(parsed.getMetadata());
            meta.put(ATTEMPTS_META, String.valueOf(Math.max(1, nextAttempts)));
            parsed.setMetadata(meta);
            return serializePayload(parsed);

        } catch (Throwable ex) {
            if (queueManager != null) {
                queueManager.emitLog(QueueLogEvent.ofWorker(
                        QueueLogEvent.Level.WARN,
                        QueueLogEvent.Category.DELAY_FORWARD_ERROR,
                        getConnectionName(),
                        getDefaultQueue(),
                        "Could not stamp " + ATTEMPTS_META + " on delayed payload, keeping original body: " + ex.getMessage(),
                        ex
                ));
            }
            return rawBody;
        }

    }

    protected void ensureSubscribed(String topic) {

        if (!subscribedTopics.contains(topic)) {
            Set<String> topics = new HashSet<>(subscribedTopics);
            topics.add(topic);

            consumer.subscribe(topics, new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    discardRevokedBuffers(partitions);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    adapter.assigned();
                }
            });
            subscribedTopics.add(topic);
        }

    }

    /**
     * Drops buffered, uncommitted records belonging to partitions revoked during a Kafka
     * consumer-group rebalance so they are not processed as stale duplicates after reassignment.
     */
    protected void discardRevokedBuffers(Collection<TopicPartition> revoked) {

        if (revoked == null || revoked.isEmpty()) {
            return;
        }

        adapter.revoke(revoked);

    }

    protected void commitRecord(ConsumerRecord<String, String> record) {
        complete(null, record);
    }

    void complete(Delivery delivery, ConsumerRecord<String, String> record) {

        pollLock.lock();

        try {
            adapter.complete(delivery != null ? delivery : adapter.find(record));
        } finally {
            pollLock.unlock();
        }

    }

    private void logCommitFailure(TopicPartition partition, KafkaException ex) {

        if (queueManager != null) {
            queueManager.emitLog(QueueLogEvent.ofWorker(QueueLogEvent.Level.WARN,
                    QueueLogEvent.Category.WORKER_LOOP_ERROR, getConnectionName(), partition.topic(),
                    "Kafka commit failed for " + partition + ", will retry on poll: " + ex.getMessage(), ex));
        }

    }

    private void redeliver(Delivery delivery) {

        pollLock.lock();

        try {
            adapter.redeliver(delivery);
        } finally {
            pollLock.unlock();
        }

    }

    void retryRecord(Delivery delivery, ConsumerRecord<String, String> record, int attempts, Duration delay) {

        pollLock.lock();

        try {

            if (delivery == null) {
                delivery = adapter.find(record);
            }

            if (!delivery.isActive()) {
                throw new QueueException("Cannot retry stale Kafka delivery at offset " + record.offset());
            }

        } finally {
            pollLock.unlock();
        }

        try {
            releaseRecord(record.topic(), record, record.value(), attempts, delay);
        } catch (RuntimeException ex) {
            redeliver(delivery);
            throw ex;
        }

        complete(delivery, record);

    }

    protected void releaseRecord(String queue,
                                 ConsumerRecord<String, String> record,
                                 String rawBody,
                                 int currentAttempts,
                                 Duration delay) {

        if (delay != null && !delay.isZero() && !delay.isNegative() && delayedJobStore != null) {
            long availableAtSec = Instant.now().plus(delay).getEpochSecond();
            String updatedBody = stampDelayedAttempts(rawBody, currentAttempts + 1);
            delayedJobStore.store(queue, updatedBody, availableAtSec);
            return;
        }

        sendRecord(queue, rawBody, currentAttempts + 1);

    }

    @Override
    public long size(String queue) {

        String target = resolveQueue(queue);
        long buffered;
        pollLock.lock();

        try {
            buffered = adapter.buffered(target);
        } finally {
            pollLock.unlock();
        }

        long delayed = delayedJobStore == null ? 0L : delayedJobStore.count(target);
        return buffered + delayed;

    }

    @Override
    public void close() {

        if (ownsDelayedStore && delayedJobStore != null) {
            closeQuietly("Kafka DelayedJobStore", () -> delayedJobStore.close());
        }

        if (ownsClient) {
            pollLock.lock();

            try {
                closeQuietly("KafkaConsumer", consumer::close);
            } finally {
                pollLock.unlock();
            }

            closeQuietly("KafkaProducer", () -> producer.close());
        }

    }

    private void closeQuietly(String resourceName, Runnable action) {

        try {
            action.run();
        } catch (Throwable ex) {
            if (queueManager != null) {
                queueManager.emitLog(QueueLogEvent.ofWorker(
                        QueueLogEvent.Level.WARN,
                        QueueLogEvent.Category.SHUTDOWN_ERROR,
                        getConnectionName(),
                        getDefaultQueue(),
                        "Error while closing " + resourceName + ": " + ex.getMessage(),
                        ex
                ));
            }
        }

    }
}
