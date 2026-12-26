package io.github.cevin.jqueue.rocketmq;

import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import io.github.cevin.jqueue.core.QueueException;
import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Pure Java Apache RocketMQ queue driver backed by {@link DefaultMQProducer}
 * and {@link DefaultLitePullConsumer}.
 * Translates JQueue queue names to RocketMQ topics (with optional tag),
 * and maps durations to RocketMQ's 18 standard delay levels.
 */
public class RocketMqQueue extends AbstractQueue {

    public static final String ATTEMPTS_PROP = "jqueueAttempts";

    /**
     * Standard RocketMQ 4.x/5.x broker delay levels in seconds (1-indexed: level 1 = 1s ... level 18 = 2h).
     */
    private static final long[] DELAY_LEVEL_SECONDS = {
            1, 5, 10, 30, 60, 120, 180, 240, 300,
            360, 420, 480, 540, 600, 1200, 1800, 3600, 7200
    };

    private final DefaultMQProducer producer;
    private final DefaultLitePullConsumer consumer;
    private final boolean ownsClient;
    private final String tag;
    private final long pollTimeoutMillis;
    private final int pullBatchSize;
    private final Set<String> subscribedTopics = ConcurrentHashMap.newKeySet();
    private final Map<String, BlockingQueue<MessageExt>> buffers = new ConcurrentHashMap<>();
    private final ReentrantLock pollLock = new ReentrantLock();

    public RocketMqQueue(String connectionName,
                         String defaultQueue,
                         JobSerializer serializer,
                         DefaultMQProducer producer,
                         DefaultLitePullConsumer consumer,
                         boolean ownsClient,
                         String tag,
                         long pollTimeoutMillis) {
        this(connectionName, defaultQueue, serializer, producer, consumer, ownsClient, tag, pollTimeoutMillis, 10);
    }

    public RocketMqQueue(String connectionName,
                         String defaultQueue,
                         JobSerializer serializer,
                         DefaultMQProducer producer,
                         DefaultLitePullConsumer consumer,
                         boolean ownsClient,
                         String tag,
                         long pollTimeoutMillis,
                         int pullBatchSize) {

        super(connectionName, defaultQueue, serializer);
        this.producer = Objects.requireNonNull(producer, "producer must not be null");
        this.consumer = Objects.requireNonNull(consumer, "consumer must not be null");
        this.ownsClient = ownsClient;
        this.tag = (tag == null || tag.isBlank()) ? "*" : tag;
        this.pollTimeoutMillis = Math.max(50L, pollTimeoutMillis);
        this.pullBatchSize = Math.max(1, pullBatchSize);

    }

    public int getPullBatchSize() {
        return pullBatchSize;
    }

    public long getPollTimeoutMillis() {
        return pollTimeoutMillis;
    }

    public String getTag() {
        return tag;
    }

    @Override
    protected String doPush(String queue, JobPayload payload) {
        return send(queue, serializePayload(payload), 1, Duration.ZERO);
    }

    @Override
    public String pushRaw(String queue, String rawPayload) {
        return send(resolveQueue(queue), rawPayload, 1, Duration.ZERO);
    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {
        return send(queue, serializePayload(payload), 1, delay);
    }

    protected String send(String topic, String rawPayload, int attempts, Duration delay) {

        String messageTag = "*".equals(tag) ? "" : tag;
        Message message = new Message(topic, messageTag, rawPayload.getBytes(StandardCharsets.UTF_8));
        message.putUserProperty(ATTEMPTS_PROP, String.valueOf(attempts));
        int delayLevel = resolveDelayLevel(delay);

        if (delayLevel > 0) {
            message.setDelayTimeLevel(delayLevel);
        }

        try {

            SendResult result = producer.send(message);
            return result != null ? result.getMsgId() : null;

        } catch (Exception e) {
            throw new QueueException("Failed to send message to RocketMQ topic: " + topic, e);
        }

    }

    /**
     * Maps a requested delay duration to the nearest RocketMQ delay level (1..18).
     */
    public static int resolveDelayLevel(Duration delay) {

        if (delay == null || delay.isZero() || delay.isNegative()) {
            return 0;
        }

        long seconds = Math.max(1L, delay.toSeconds());

        for (int i = 0; i < DELAY_LEVEL_SECONDS.length; i++) {
            if (seconds <= DELAY_LEVEL_SECONDS[i]) {
                return i + 1;
            }
        }

        return DELAY_LEVEL_SECONDS.length;

    }

    @Override
    protected Job doPop(String queue) {

        ensureSubscribed(queue);
        BlockingQueue<MessageExt> buffer = buffers.computeIfAbsent(queue, k -> new LinkedBlockingQueue<>());
        MessageExt ext = buffer.poll();

        if (ext == null) {
            pollLock.lock();

            try {

                ext = buffer.poll();

                if (ext == null) {
                    List<MessageExt> polled = consumer.poll(pollTimeoutMillis);

                    if (polled != null) {
                        for (MessageExt item : polled) {
                            buffers.computeIfAbsent(item.getTopic(), k -> new LinkedBlockingQueue<>()).offer(item);
                        }
                    }

                    ext = buffer.poll();
                }

            } finally {
                pollLock.unlock();
            }
        }

        if (ext == null) {
            return null;
        }

        String raw = new String(ext.getBody(), StandardCharsets.UTF_8);
        JobPayload payload = deserializePayload(raw);
        int attempts = extractAttempts(ext);
        return new RocketMqJob(this, queue, getConnectionName(), ext, raw, payload, attempts);

    }

    protected int extractAttempts(MessageExt ext) {

        String prop = ext.getUserProperty(ATTEMPTS_PROP);

        if (prop != null && !prop.isBlank()) {
            try {
                return Math.max(1, Integer.parseInt(prop.trim()));
            } catch (NumberFormatException ignored) {
            }
        }

        return Math.max(1, ext.getReconsumeTimes() + 1);

    }

    protected void ensureSubscribed(String topic) {

        if (subscribedTopics.add(topic)) {
            try {
                consumer.subscribe(topic, tag);
            } catch (MQClientException e) {
                subscribedTopics.remove(topic);
                throw new QueueException("Failed to subscribe RocketMQ topic: " + topic, e);
            }
        }

    }

    protected void ackMessage(String queue, MessageExt message) {
        // DefaultLitePullConsumer commits offsets automatically or via commitSync()
    }

    protected void releaseMessage(String queue, String rawBody, int currentAttempts, Duration delay) {
        send(queue, rawBody, currentAttempts + 1, delay);
    }

    @Override
    public long size(String queue) {

        BlockingQueue<MessageExt> buffer = buffers.get(resolveQueue(queue));
        return buffer == null ? 0L : buffer.size();

    }

    @Override
    public void close() {

        if (ownsClient) {
            consumer.shutdown();
            producer.shutdown();
        }

    }
}
