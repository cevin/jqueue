package io.github.cevin.jqueue.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;
import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JobSerializer;
import io.github.cevin.jqueue.core.QueueException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Pure Java RabbitMQ queue driver.
 * Supports immediate publish, delayed publish via DLX + per-message TTL queue (zero plugin required),
 * manual ACK on delete, and attempt-tracked republish on release.
 */
public class RabbitMqQueue extends AbstractQueue {

    public static final String ATTEMPTS_HEADER = "x-jqueue-attempts";

    private final Connection connection;
    private final boolean ownsConnection;
    private final boolean autoDeclare;
    private final String delayQueueSuffix;
    private final ReentrantLock channelLock = new ReentrantLock();
    private Channel channel;

    public RabbitMqQueue(String connectionName,
                         String defaultQueue,
                         JobSerializer serializer,
                         Connection connection,
                         boolean ownsConnection,
                         boolean autoDeclare,
                         String delayQueueSuffix) {

        super(connectionName, defaultQueue, serializer);
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.ownsConnection = ownsConnection;
        this.autoDeclare = autoDeclare;
        this.delayQueueSuffix = (delayQueueSuffix == null || delayQueueSuffix.isBlank()) ? ".delay" : delayQueueSuffix;

    }

    protected Channel channel() throws IOException {

        channelLock.lock();

        try {

            if (channel == null || !channel.isOpen()) {
                channel = connection.createChannel();
            }

            return channel;

        } finally {
            channelLock.unlock();
        }

    }

    protected void ensureQueue(Channel ch, String queue) throws IOException {

        if (autoDeclare) {
            ch.queueDeclare(queue, true, false, false, null);
        }

    }

    protected String ensureDelayQueue(Channel ch, String targetQueue) throws IOException {

        String delayQueue = targetQueue + delayQueueSuffix;

        if (autoDeclare) {
            Map<String, Object> args = new HashMap<>();
            args.put("x-dead-letter-exchange", "");
            args.put("x-dead-letter-routing-key", targetQueue);
            ch.queueDeclare(delayQueue, true, false, false, args);
        }

        return delayQueue;

    }

    @Override
    protected String doPush(String queue, JobPayload payload) {

        publish(queue, serializePayload(payload), 1, Duration.ZERO);
        return payload.getId();

    }

    @Override
    public String pushRaw(String queue, String rawPayload) {

        String targetQueue = resolveQueue(queue);
        publish(targetQueue, rawPayload, 1, Duration.ZERO);
        return deserializePayload(rawPayload).getId();

    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {

        publish(queue, serializePayload(payload), 1, delay);
        return payload.getId();

    }

    protected void publish(String queue, String rawPayload, int attempts, Duration delay) {

        channelLock.lock();

        try {

            Channel ch = channel();
            ensureQueue(ch, queue);
            Map<String, Object> headers = new HashMap<>();
            headers.put(ATTEMPTS_HEADER, attempts);

            AMQP.BasicProperties.Builder props = new AMQP.BasicProperties.Builder()
                    .contentType("application/json")
                    .deliveryMode(2)
                    .headers(headers);

            String routingKey = queue;

            if (delay != null && !delay.isZero() && !delay.isNegative()) {
                routingKey = ensureDelayQueue(ch, queue);
                props.expiration(String.valueOf(delay.toMillis()));
            }

            ch.basicPublish("", routingKey, props.build(), rawPayload.getBytes(StandardCharsets.UTF_8));

        } catch (IOException e) {
            throw new QueueException("Failed to publish job to RabbitMQ queue: " + queue, e);
        } finally {
            channelLock.unlock();
        }

    }

    @Override
    protected Job doPop(String queue) {

        channelLock.lock();

        try {

            Channel ch = channel();
            ensureQueue(ch, queue);
            GetResponse response = ch.basicGet(queue, false);

            if (response == null) {
                return null;
            }

            String raw = new String(response.getBody(), StandardCharsets.UTF_8);
            JobPayload payload = deserializePayload(raw);
            int attempts = extractAttempts(response.getProps());
            return new RabbitMqJob(
                    this,
                    queue,
                    getConnectionName(),
                    response.getEnvelope().getDeliveryTag(),
                    raw,
                    payload,
                    attempts
            );

        } catch (IOException e) {
            throw new QueueException("Failed to pop job from RabbitMQ queue: " + queue, e);
        } finally {
            channelLock.unlock();
        }

    }

    protected int extractAttempts(AMQP.BasicProperties props) {

        if (props == null || props.getHeaders() == null) {
            return 1;
        }

        Object val = props.getHeaders().get(ATTEMPTS_HEADER);

        if (val instanceof Number n) {
            return Math.max(1, n.intValue());
        }

        return 1;

    }

    protected void ack(long deliveryTag) {

        channelLock.lock();

        try {
            channel().basicAck(deliveryTag, false);
        } catch (IOException e) {
            throw new QueueException("Failed to ack RabbitMQ deliveryTag: " + deliveryTag, e);
        } finally {
            channelLock.unlock();
        }

    }

    protected void releaseMessage(String queue,
                                  long deliveryTag,
                                  String rawBody,
                                  int currentAttempts,
                                  Duration delay) {

        channelLock.lock();

        try {
            publish(queue, rawBody, currentAttempts + 1, delay);
            ack(deliveryTag);

        } finally {
            channelLock.unlock();
        }

    }

    @Override
    public long size(String queue) {

        channelLock.lock();

        try {

            Channel ch = channel();
            String target = resolveQueue(queue);
            ensureQueue(ch, target);
            return ch.messageCount(target);

        } catch (IOException e) {
            throw new QueueException("Failed to get RabbitMQ queue size: " + queue, e);
        } finally {
            channelLock.unlock();
        }

    }

    @Override
    public void close() {

        channelLock.lock();

        try {

            try {
                if (channel != null && channel.isOpen()) {
                    channel.close();
                }

            } catch (IOException | TimeoutException ignored) {
            }

            if (ownsConnection) {
                try {
                    if (connection.isOpen()) {
                        connection.close();
                    }

                } catch (IOException ignored) {
                }
            }

        } finally {
            channelLock.unlock();
        }

    }
}
