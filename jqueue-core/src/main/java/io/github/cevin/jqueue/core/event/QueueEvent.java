package io.github.cevin.jqueue.core.event;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;

/**
 * Rich, immutable snapshot emitted at every stage of a job's lifecycle so interceptors
 * and listeners always know the connection, queue, job id, handler, data type, payload,
 * attempts, delay, elapsed duration, metadata, and exception.
 */
public record QueueEvent(
        EventType type,
        String connectionName,
        String queueName,
        String jobId,
        String handlerName,
        String dataType,
        String rawData,
        String rawPayload,
        int attempts,
        Integer maxTries,
        Duration delay,
        Duration elapsed,
        Map<String, String> metadata,
        Throwable exception,
        Instant timestamp
) {

    public String traceId() {
        return metadata == null ? null : metadata.get(JobPayload.META_TRACE_ID);
    }

    public enum EventType {
        DISPATCHING,
        DISPATCHED,
        JOB_RECEIVED,
        JOB_STARTING,
        JOB_SUCCEEDED,
        JOB_EXCEPTION,
        JOB_RETRYING,
        JOB_FAILED
    }

    public static QueueEvent ofPayload(EventType type,
                                       String connectionName,
                                       String queueName,
                                       JobPayload payload,
                                       String rawPayload,
                                       int attempts,
                                       Duration delay,
                                       Duration elapsed,
                                       Throwable exception) {

        return new QueueEvent(
                type,
                connectionName,
                queueName,
                payload == null ? null : payload.getId(),
                payload == null ? null : payload.getHandler(),
                payload == null ? null : payload.getDataType(),
                payload == null ? null : payload.getData(),
                rawPayload,
                attempts,
                payload == null ? null : payload.getMaxTries(),
                delay == null ? Duration.ZERO : delay,
                elapsed == null ? Duration.ZERO : elapsed,
                payload == null ? Collections.emptyMap() : Collections.unmodifiableMap(payload.getMetadata()),
                exception,
                Instant.now()
        );

    }

    public static QueueEvent ofJob(EventType type,
                                   Job job,
                                   Duration delay,
                                   Duration elapsed,
                                   Throwable exception) {

        return ofPayload(
                type,
                job.getConnectionName(),
                job.getQueue(),
                job.getPayload(),
                job.getRawBody(),
                job.attempts(),
                delay,
                elapsed,
                exception
        );

    }

}
