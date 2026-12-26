package io.github.cevin.jqueue.core.event;

import io.github.cevin.jqueue.core.job.Job;

/**
 * Immutable snapshot of an internal JQueue log entry passed to {@link QueueInterceptor#onLog(QueueLogEvent)}
 * before writing to SLF4J, allowing callers to suppress, sample, rate-limit, or reroute logs
 * based on connection, queue, handler, traceId, attempt, category, or exception type.
 */
public record QueueLogEvent(
        Level level,
        String category,
        String connectionName,
        String queueName,
        String jobId,
        String handlerName,
        String traceId,
        int attempt,
        String message,
        Throwable error,
        boolean includeStackTrace
) {

    public static final String CATEGORY_WORKER_LOOP_ERROR = "worker.loop.error";
    public static final String CATEGORY_JOB_FAILED_ATTEMPT = "job.failed.attempt";
    public static final String CATEGORY_JOB_MISSING_CONSUMER = "job.missing_consumer";
    public static final String CATEGORY_FAILED_JOB_LOG_ERROR = "failed_job.log.error";
    public static final String CATEGORY_HOOK_ERROR = "hook.error";
    public static final String CATEGORY_LISTENER_ERROR = "listener.error";
    public static final String CATEGORY_INTERCEPTOR_ERROR = "interceptor.error";
    public static final String CATEGORY_DISPATCH_UNIQUE_CONFLICT = "dispatch.unique_conflict";
    public static final String CATEGORY_SHUTDOWN_ERROR = "shutdown.error";

    public enum Level {
        DEBUG, INFO, WARN, ERROR
    }

    public static QueueLogEvent ofWorker(Level level,
                                         String category,
                                         String connectionName,
                                         String queueName,
                                         String message,
                                         Throwable error) {
        return new QueueLogEvent(level, category, connectionName, queueName, null, null, null, 0, message, error, error != null);
    }

    public static QueueLogEvent ofJob(Level level,
                                      String category,
                                      Job job,
                                      String message,
                                      Throwable error,
                                      boolean includeStackTrace) {

        String handler = job.getPayload() == null ? null : job.getPayload().getHandler();
        String traceId = job.getPayload() == null ? null : job.getPayload().getTraceId();
        return new QueueLogEvent(
                level,
                category,
                job.getConnectionName(),
                job.getQueue(),
                job.getJobId(),
                handler,
                traceId,
                job.attempts(),
                message,
                error,
                includeStackTrace
        );

    }

    public static QueueLogEvent ofEvent(Level level,
                                        String category,
                                        QueueEvent event,
                                        String message,
                                        Throwable error) {
        return new QueueLogEvent(
                level,
                category,
                event.connectionName(),
                event.queueName(),
                event.jobId(),
                event.handlerName(),
                event.traceId(),
                event.attempts(),
                message,
                error,
                error != null
        );
    }
}
