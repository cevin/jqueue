package io.github.cevin.jqueue.core;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.Queue;

import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.consumer.QueueJob;
import io.github.cevin.jqueue.core.event.QueueEvent;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.event.QueueLogEvent;
import io.github.cevin.jqueue.core.serialization.JobSerializer;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Fluent Laravel-style job dispatcher.
 * Example:
 * <pre>{@code
 * dispatcher.dispatch(SendEmailConsumer.class, new EmailPayload("a@b.com"))
 *           .onConnection("redis")
 *           .onQueue("emails")
 *           .delay(Duration.ofSeconds(10))
 *           .send();
 * }</pre>
 */
public class QueueDispatcher {

    private final QueueManager queueManager;

    public QueueDispatcher(QueueManager queueManager) {
        this.queueManager = Objects.requireNonNull(queueManager, "queueManager must not be null");
    }

    public String dispatchNow(String handlerName, Object data) {
        return dispatch(handlerName, data).send();
    }

    public String dispatchNow(Class<? extends QueueConsumer<?>> consumerClass, Object data) {

        return dispatch(consumerClass, data).send();
    }

    /**
     * Dispatches a self-contained Laravel-style {@link QueueJob} directly:
     * {@code dispatcher.dispatch(new SendEmailJob("a@b.com"))}.
     */
    public String dispatch(QueueJob job) {
        return dispatchJob(job).send();
    }

    /**
     * Creates a fluent {@link PendingDispatch} for a self-contained {@link QueueJob},
     * allowing overrides such as {@code .onConnection(...)}, {@code .onQueue(...)}, {@code .delay(...)}.
     */
    public PendingDispatch dispatchJob(QueueJob job) {

        Objects.requireNonNull(job, "job must not be null");
        PendingDispatch pending = new PendingDispatch(
                queueManager, QueueJob.HANDLER_PREFIX + job.getClass().getName(), job
        );

        if (job.connection() != null && !job.connection().isBlank()) {
            pending.onConnection(job.connection());
        }

        if (job.queue() != null && !job.queue().isBlank()) {
            pending.onQueue(job.queue());
        }

        if (job.delay() != null && !job.delay().isZero() && !job.delay().isNegative()) {
            pending.delay(job.delay());
        }

        pending.maxTries(job.maxTries());
        pending.backoff(job.backoff());
        pending.timeoutSeconds(job.timeoutSeconds());
        return pending;

    }

    public PendingDispatch dispatch(String handlerName, Object data) {
        return new PendingDispatch(queueManager, handlerName, data);
    }

    public PendingDispatch dispatch(Class<? extends QueueConsumer<?>> consumerClass, Object data) {

        return new PendingDispatch(queueManager, consumerClass.getName(), data);
    }

    public PendingDispatch dispatch(QueueConsumer<?> consumer, Object data) {

        PendingDispatch pending = new PendingDispatch(queueManager, consumer.handlerName(), data);

        if (consumer.connection() != null && !consumer.connection().isBlank()) {
            pending.onConnection(consumer.connection());
        }

        if (consumer.queue() != null && !consumer.queue().isBlank()) {
            pending.onQueue(consumer.queue());
        }

        pending.maxTries(consumer.maxTries());
        pending.backoff(consumer.backoff());
        pending.timeoutSeconds(consumer.timeoutSeconds());
        return pending;

    }

    public static class PendingDispatch {
        // Core dispatch target
        private final QueueManager queueManager;
        private final String handlerName;
        private final Object data;

        // Routing (connection & queue)
        private String connectionName;
        private String queueName;

        // Scheduling, retry & timeout policy
        private Duration delay = Duration.ZERO;
        private int maxTries = 3;
        private long backoffSeconds = 0L;
        private long timeoutSeconds = 60L;

        // Uniqueness lock (anti-duplication)
        private String uniqueKey;
        private Duration uniqueTtl = Duration.ofMinutes(5);

        // Transaction & tracing context
        private boolean afterCommit = false;
        private String traceId;
        private final Map<String, String> metadata = new LinkedHashMap<>();

        public PendingDispatch(QueueManager queueManager, String handlerName, Object data) {

            this.queueManager = queueManager;
            this.handlerName = handlerName;
            this.data = data;

        }

        public PendingDispatch onConnection(String connectionName) {

            this.connectionName = connectionName;
            return this;

        }

        public PendingDispatch onQueue(String queueName) {

            this.queueName = queueName;
            return this;

        }

        public PendingDispatch delay(Duration delay) {

            this.delay = (delay == null || delay.isNegative()) ? Duration.ZERO : delay;
            return this;

        }

        public PendingDispatch maxTries(int maxTries) {

            this.maxTries = Math.max(1, maxTries);
            return this;

        }

        public PendingDispatch backoff(Duration backoff) {

            this.backoffSeconds = (backoff == null || backoff.isNegative()) ? 0L : backoff.toSeconds();
            return this;

        }

        public PendingDispatch timeoutSeconds(long timeoutSeconds) {

            this.timeoutSeconds = Math.max(1L, timeoutSeconds);
            return this;

        }

        public PendingDispatch metadata(String key, String value) {

            this.metadata.put(key, value);
            return this;

        }

        public PendingDispatch metadata(Map<String, String> values) {

            if (values != null) {
                this.metadata.putAll(values);
            }

            return this;

        }

        /**
         * Ensures only one job with the given {@code uniqueKey} can be enqueued within {@code ttl}
         * (mirrors Laravel {@code ShouldBeUnique}).
         */
        public PendingDispatch unique(String uniqueKey, Duration ttl) {

            this.uniqueKey = uniqueKey;
            this.uniqueTtl = (ttl == null || ttl.isNegative() || ttl.isZero()) ? Duration.ofMinutes(5) : ttl;
            return this;

        }

        public PendingDispatch traceId(String traceId) {

            this.traceId = traceId;
            return this;

        }

        /**
         * Defers dispatching until the current transaction commits
         * (mirrors Laravel {@code ->afterCommit()}).
         */
        public PendingDispatch afterCommit() {

            this.afterCommit = true;
            return this;

        }

        public String send() {

            // Capture caller MDC traceId on the dispatching thread before any afterCommit deferral
            if ((traceId == null || traceId.isBlank()) && !metadata.containsKey(JobPayload.META_TRACE_ID)) {
                String mdcTraceId = org.slf4j.MDC.get(queueManager.getTraceIdKey());

                if (mdcTraceId != null && !mdcTraceId.isBlank()) {
                    traceId = mdcTraceId;
                }
            }

            if (traceId != null && !traceId.isBlank()) {
                metadata.put(JobPayload.META_TRACE_ID, traceId);
            }

            if (afterCommit) {
                AtomicReference<String> ref = new AtomicReference<>();
                queueManager.getTransactionSupport().runAfterCommit(() -> ref.set(doSend()));
                return ref.get();
            }

            return doSend();

        }

        private String doSend() {

            String acquiredLockKey = null;

            if (uniqueKey != null && !uniqueKey.isBlank()) {
                String lockKey = "unique:" + uniqueKey;

                if (!queueManager.getJobLockProvider().acquire(lockKey, uniqueTtl)) {
                    queueManager.emitLog(new QueueLogEvent(
                            QueueLogEvent.Level.DEBUG,
                            QueueLogEvent.Category.DISPATCH_UNIQUE_CONFLICT,
                            connectionName,
                            queueName,
                            null,
                            handlerName,
                            traceId,
                            0,
                            "Skipped duplicate unique job '" + handlerName + "' for lock key: " + lockKey,
                            null,
                            false
                    ));
                    return null;
                }

                acquiredLockKey = lockKey;
                metadata.put(JobPayload.META_UNIQUE_LOCK, lockKey);
            }

            Queue queue = queueManager.connection(connectionName);
            String targetQueue = (queueName == null || queueName.isBlank()) ? queue.getDefaultQueue() : queueName;

            JobSerializer serializer = queueManager.getSerializer();
            String serializedData = serializer.serializeData(data);

            Instant now = Instant.now();
            JobPayload payload = JobPayload.builder()
                    .handler(handlerName)
                    .data(serializedData)
                    .dataType(data == null ? null : data.getClass().getName())
                    .queue(targetQueue)
                    .maxTries(maxTries)
                    .backoffSeconds(backoffSeconds)
                    .timeoutSeconds(timeoutSeconds)
                    .pushedAt(now)
                    .availableAt(delay.isZero() ? now : now.plus(delay))
                    .metadata(metadata)
                    .build();

            QueueEvent dispatchingEvent = QueueEvent.ofPayload(
                    QueueEvent.EventType.DISPATCHING,
                    queue.getConnectionName(),
                    targetQueue,
                    payload,
                    null,
                    0,
                    delay,
                    Duration.ZERO,
                    null
            );

            for (QueueInterceptor interceptor : queueManager.getInterceptors()) {
                if (!interceptor.onDispatching(dispatchingEvent)) {
                    if (acquiredLockKey != null) {
                        queueManager.getJobLockProvider().release(acquiredLockKey);
                    }
                    return null;
                }
            }

            long startNanos = System.nanoTime();
            String jobId = delay.isZero()
                    ? queue.push(targetQueue, payload)
                    : queue.later(targetQueue, delay, payload);
            payload.setId(jobId != null ? jobId : payload.getId());

            QueueEvent dispatchedEvent = QueueEvent.ofPayload(
                    QueueEvent.EventType.DISPATCHED,
                    queue.getConnectionName(),
                    targetQueue,
                    payload,
                    null,
                    0,
                    delay,
                    Duration.ofNanos(System.nanoTime() - startNanos),
                    null
            );

            for (QueueInterceptor interceptor : queueManager.getInterceptors()) {
                try {
                    interceptor.onDispatched(dispatchedEvent);
                } catch (Throwable ex) {
                    queueManager.emitLog(QueueLogEvent.ofEvent(
                            QueueLogEvent.Level.ERROR,
                            QueueLogEvent.Category.INTERCEPTOR_ERROR,
                            dispatchedEvent,
                            "Error in QueueInterceptor.onDispatched for job " + dispatchedEvent.jobId() + ": " + ex.getMessage(),
                            ex
                    ));
                }
            }

            return jobId;

        }
    }
}
