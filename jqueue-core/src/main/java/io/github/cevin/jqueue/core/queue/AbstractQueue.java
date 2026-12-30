package io.github.cevin.jqueue.core.queue;

import io.github.cevin.jqueue.core.job.DispatchResult;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;

import io.github.cevin.jqueue.core.serialization.JobSerializer;
import io.github.cevin.jqueue.core.serialization.MalformedPayloadException;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Base template class for all queue adapters.
 * Provides protected hook methods so subclasses can override individual steps
 * (queue name resolution, payload decoration, serialization, lifecycle callbacks)
 * without reimplementing the entire driver.
 */
public abstract class AbstractQueue implements Queue {

    private final String connectionName;
    private final String defaultQueue;
    private final JobSerializer serializer;

    protected AbstractQueue(String connectionName, String defaultQueue, JobSerializer serializer) {

        this.connectionName = Objects.requireNonNull(connectionName, "connectionName must not be null");
        this.defaultQueue = (defaultQueue == null || defaultQueue.isBlank()) ? "default" : defaultQueue;
        this.serializer = Objects.requireNonNull(serializer, "serializer must not be null");

    }

    @Override
    public String getConnectionName() {
        return connectionName;
    }

    @Override
    public String getDefaultQueue() {
        return defaultQueue;
    }

    public JobSerializer getSerializer() {
        return serializer;
    }

    protected String resolveQueue(String queue) {
        return (queue == null || queue.isBlank()) ? defaultQueue : queue;
    }

    protected JobPayload preparePayload(String queue, JobPayload payload, Duration delay) {

        String targetQueue = resolveQueue(queue);
        payload.setQueue(targetQueue);

        if (payload.getConnection() == null) {
            payload.setConnection(connectionName);
        }

        Instant now = Instant.now();

        if (payload.getPushedAt() == null) {
            payload.setPushedAt(now);
        }

        if (delay != null && !delay.isZero() && !delay.isNegative()) {
            payload.setAvailableAt(now.plus(delay));
        } else if (payload.getAvailableAt() == null) {
            payload.setAvailableAt(now);
        }

        return payload;

    }

    protected String serializePayload(JobPayload payload) {
        return serializer.serializePayload(payload);
    }

    protected JobPayload deserializePayload(String rawBody) {
        return serializer.deserializePayload(rawBody);
    }

    /** For reserved deliveries only. Preserve the driver's receipt and raw body for final failure handling. */
    protected JobPayload decodeDelivery(String rawBody) {

        try {

            JobPayload payload = rawBody == null ? null : deserializePayload(rawBody);

            if (payload == null || payload.getId() == null || payload.getHandler() == null || payload.getHandler().isBlank()) {
                throw new MalformedPayloadException("Missing job payload, id or handler", null);
            }

            return payload;

        } catch (MalformedPayloadException ex) {
            return JobPayload.malformed(ex);
        }

    }

    protected void beforePush(String queue, JobPayload payload, Duration delay) {
        // Extension point for subclasses
    }

    protected void afterPush(String queue, JobPayload payload, String jobId, Duration delay) {
        // Extension point for subclasses
    }

    protected void beforePop(String queue) {
        // Extension point for subclasses
    }

    protected void afterPop(String queue, Job job) {
        // Extension point for subclasses
    }

    @Override
    public DispatchResult push(String queue, JobPayload payload) {

        String targetQueue = resolveQueue(queue);
        String handler = payload == null ? null : payload.getHandler();
        String traceId = payload == null ? null : payload.getTraceId();

        try {

            JobPayload prepared = preparePayload(targetQueue, payload, Duration.ZERO);
            beforePush(targetQueue, prepared, Duration.ZERO);
            String jobId = doPush(targetQueue, prepared);

            if (jobId == null) {
                return DispatchResult.failed(connectionName, targetQueue, handler, traceId, null);
            }

            afterPush(targetQueue, prepared, jobId, Duration.ZERO);
            return DispatchResult.success(jobId, connectionName, targetQueue, handler, traceId);

        } catch (Throwable ex) {
            return DispatchResult.failed(connectionName, targetQueue, handler, traceId, ex);
        }

    }

    @Override
    public DispatchResult later(String queue, Duration delay, JobPayload payload) {

        Duration effectiveDelay = (delay == null || delay.isNegative()) ? Duration.ZERO : delay;

        if (effectiveDelay.isZero()) {
            return push(queue, payload);
        }

        String targetQueue = resolveQueue(queue);
        String handler = payload == null ? null : payload.getHandler();
        String traceId = payload == null ? null : payload.getTraceId();

        try {

            JobPayload prepared = preparePayload(targetQueue, payload, effectiveDelay);
            beforePush(targetQueue, prepared, effectiveDelay);
            String jobId = doLater(targetQueue, effectiveDelay, prepared);

            if (jobId == null) {
                return DispatchResult.failed(connectionName, targetQueue, handler, traceId, null);
            }

            afterPush(targetQueue, prepared, jobId, effectiveDelay);
            return DispatchResult.success(jobId, connectionName, targetQueue, handler, traceId);

        } catch (Throwable ex) {
            return DispatchResult.failed(connectionName, targetQueue, handler, traceId, ex);
        }

    }

    @Override
    public Job pop(String queue) {

        String targetQueue = resolveQueue(queue);
        beforePop(targetQueue);
        Job job = doPop(targetQueue);
        afterPop(targetQueue, job);
        return job;

    }

    protected abstract String doPush(String queue, JobPayload payload);

    protected abstract String doLater(String queue, Duration delay, JobPayload payload);

    protected abstract Job doPop(String queue);
}
