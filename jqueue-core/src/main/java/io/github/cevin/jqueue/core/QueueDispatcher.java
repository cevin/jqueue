package io.github.cevin.jqueue.core;

import io.github.cevin.jqueue.core.job.DispatchResult;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.Queue;

import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.consumer.JQueueJob;
import io.github.cevin.jqueue.core.event.QueueEvent;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.event.QueueLogEvent;
import io.github.cevin.jqueue.core.lock.JobLockProvider;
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

    public DispatchResult dispatchNow(String handlerName, Object data) {
        return dispatch(handlerName, data).send();
    }

    public DispatchResult dispatchNow(Class<? extends QueueConsumer<?>> consumerClass, Object data) {
        return dispatch(consumerClass, data).send();
    }

    /**
     * Dispatches a self-contained Laravel-style {@link JQueueJob} directly:
     * {@code dispatcher.dispatch(new SendEmailJob("a@b.com"))}.
     */
    public DispatchResult dispatch(JQueueJob job) {
        return dispatchJob(job).send();
    }

    /**
     * Creates a fluent {@link PendingDispatch} for a self-contained {@link JQueueJob},
     * allowing overrides such as {@code .onConnection(...)}, {@code .onQueue(...)}, {@code .delay(...)}.
     */
    public PendingDispatch dispatchJob(JQueueJob job) {

        Objects.requireNonNull(job, "job must not be null");
        PendingDispatch pending = new PendingDispatch(
                queueManager, JQueueJob.HANDLER_PREFIX + job.getClass().getName(), job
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
        private Integer maxTries;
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

        public PendingDispatch maxTries(Integer maxTries) {

            this.maxTries = maxTries == null ? null : Math.max(1, maxTries);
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

        public DispatchResult send() {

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
                AtomicReference<DispatchResult> ref = new AtomicReference<>();
                queueManager.getTransactionSupport().runAfterCommit(() -> ref.set(doSend()));
                DispatchResult result = ref.get();
                return result != null ? result : DispatchResult.deferred(connectionName, queueName, handlerName, traceId);
            }

            return doSend();

        }

        /**
         * Sends the job and throws an exception if dispatching does not succeed.
         * <p>
         * Returns the {@link DispatchResult} when the job is enqueued or deferred via {@link #afterCommit()}.
         * Rethrows {@link RuntimeException} causes directly; wraps checked exceptions and non-exception
         * failures (including {@code LOCKED}/{@code CANCELLED} or {@code null} driver results) in {@link QueueException}.
         */
        public DispatchResult sendOrException() {

            DispatchResult result = send();

            if (result.isSuccess() || result.isDeferred()) {
                return result;
            }

            throw result.toFailureException();

        }

        private DispatchResult doSend() {

            JobLockProvider acquiredLockProvider = null;
            String acquiredLockKey = null;

            if (uniqueKey != null && !uniqueKey.isBlank()) {
                String lockKey = "unique:" + uniqueKey;

                try {

                    JobLockProvider lockProvider = queueManager.resolveJobLockProvider(connectionName);

                    if (lockProvider == null) {
                        QueueException ex = new QueueException(
                                "Unique lock requested for job '" + handlerName + "' on connection '"
                                        + (connectionName != null ? connectionName : queueManager.getDefaultConnection())
                                        + "', but no JobLockProvider is configured"
                        );
                        queueManager.emitLog(new QueueLogEvent(
                                QueueLogEvent.Level.ERROR,
                                QueueLogEvent.Category.DISPATCH_ERROR,
                                connectionName,
                                queueName,
                                null,
                                handlerName,
                                traceId,
                                0,
                                ex.getMessage(),
                                ex,
                                false
                        ));
                        return DispatchResult.failed(connectionName, queueName, handlerName, traceId, ex);
                    }

                    if (!lockProvider.acquire(lockKey, uniqueTtl)) {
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
                        return DispatchResult.locked(connectionName, queueName, handlerName, traceId);
                    }

                    acquiredLockProvider = lockProvider;

                } catch (Throwable ex) {
                    queueManager.emitLog(new QueueLogEvent(
                            QueueLogEvent.Level.ERROR,
                            QueueLogEvent.Category.DISPATCH_ERROR,
                            connectionName,
                            queueName,
                            null,
                            handlerName,
                            traceId,
                            0,
                            "Failed to acquire unique lock '" + lockKey + "' for job '" + handlerName + "': " + ex.getMessage(),
                            ex,
                            true
                    ));
                    return DispatchResult.failed(connectionName, queueName, handlerName, traceId, ex);
                }

                acquiredLockKey = lockKey;
                metadata.put(JobPayload.META_UNIQUE_LOCK, lockKey);
            }

            Queue queue;
            String targetQueue;
            JobPayload payload;

            try {

                queue = queueManager.connection(connectionName);
                targetQueue = (queueName == null || queueName.isBlank()) ? queue.getDefaultQueue() : queueName;

                JobSerializer serializer = queueManager.getSerializer();
                String serializedData = serializer.serializeData(data);

                Instant now = Instant.now();
                payload = JobPayload.builder()
                        .handler(handlerName)
                        .data(serializedData)
                        .dataType(data == null ? null : data.getClass().getName())
                        .connection(queue.getConnectionName())
                        .queue(targetQueue)
                        .maxTries(maxTries)
                        .backoffSeconds(backoffSeconds)
                        .timeoutSeconds(timeoutSeconds)
                        .pushedAt(now)
                        .availableAt(delay.isZero() ? now : now.plus(delay))
                        .metadata(metadata)
                        .build();

            } catch (Throwable ex) {
                releaseLockSafely(acquiredLockProvider, acquiredLockKey, connectionName, queueName, traceId);
                queueManager.emitLog(new QueueLogEvent(
                        QueueLogEvent.Level.ERROR,
                        QueueLogEvent.Category.DISPATCH_ERROR,
                        connectionName,
                        queueName,
                        null,
                        handlerName,
                        traceId,
                        0,
                        "Failed to prepare job '" + handlerName + "' for dispatch: " + ex.getMessage(),
                        ex,
                        true
                ));
                return DispatchResult.failed(connectionName, queueName, handlerName, traceId, ex);
            }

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
                try {

                    if (!interceptor.onDispatching(dispatchingEvent)) {
                        releaseLockSafely(acquiredLockProvider, acquiredLockKey, queue.getConnectionName(), targetQueue, payload.getTraceId());
                        return DispatchResult.cancelled(queue.getConnectionName(), targetQueue, handlerName, payload.getTraceId());
                    }

                } catch (Throwable ex) {
                    releaseLockSafely(acquiredLockProvider, acquiredLockKey, queue.getConnectionName(), targetQueue, payload.getTraceId());
                    queueManager.emitLog(QueueLogEvent.ofEvent(
                            QueueLogEvent.Level.ERROR,
                            QueueLogEvent.Category.INTERCEPTOR_ERROR,
                            dispatchingEvent,
                            "Error in QueueInterceptor.onDispatching for job '" + handlerName + "': " + ex.getMessage(),
                            ex
                    ));
                    return DispatchResult.failed(queue.getConnectionName(), targetQueue, handlerName, payload.getTraceId(), ex);
                }
            }

            long startNanos = System.nanoTime();
            DispatchResult pushResult = delay.isZero()
                    ? queue.push(targetQueue, payload)
                    : queue.later(targetQueue, delay, payload);

            if (!pushResult.isSuccess()) {
                releaseLockSafely(acquiredLockProvider, acquiredLockKey, queue.getConnectionName(), targetQueue, payload.getTraceId());

                if (pushResult.hasException()) {
                    Throwable ex = pushResult.exception();
                    queueManager.emitLog(new QueueLogEvent(
                            QueueLogEvent.Level.ERROR,
                            QueueLogEvent.Category.DISPATCH_ERROR,
                            queue.getConnectionName(),
                            targetQueue,
                            null,
                            handlerName,
                            payload.getTraceId(),
                            0,
                            "Failed to push job '" + handlerName + "' to queue '" + targetQueue + "': " + ex.getMessage(),
                            ex,
                            true
                    ));
                }

                return DispatchResult.failed(
                        queue.getConnectionName(),
                        targetQueue,
                        handlerName,
                        payload.getTraceId(),
                        pushResult.exception()
                );
            }

            String jobId = pushResult.jobId();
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

            return DispatchResult.success(jobId, queue.getConnectionName(), targetQueue, handlerName, payload.getTraceId());

        }

        private void releaseLockSafely(JobLockProvider lockProvider, String lockKey, String conn, String queue, String currentTraceId) {

            if (lockProvider == null || lockKey == null || lockKey.isBlank()) {
                return;
            }

            try {
                lockProvider.release(lockKey);
            } catch (Throwable ex) {
                queueManager.emitLog(new QueueLogEvent(
                        QueueLogEvent.Level.WARN,
                        QueueLogEvent.Category.DISPATCH_ERROR,
                        conn,
                        queue,
                        null,
                        handlerName,
                        currentTraceId,
                        0,
                        "Failed to release unique lock '" + lockKey + "' after aborted dispatch: " + ex.getMessage(),
                        ex,
                        true
                ));
            }

        }
    }
}
