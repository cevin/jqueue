package io.github.cevin.jqueue.core.event;

import io.github.cevin.jqueue.core.job.Job;

/**
 * Immutable snapshot of an internal JQueue log entry passed to {@link QueueInterceptor#onLog(QueueLogEvent)}
 * before writing to SLF4J, allowing callers to suppress, sample, rate-limit, or reroute logs
 * based on connection, queue, handler, traceId, attempt, category, or exception type.
 */
public record QueueLogEvent(
        Level level,
        Category category,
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

    public enum Level {
        DEBUG, INFO, WARN, ERROR
    }

    public enum Category {

        WORKER_LOOP_ERROR("worker.loop.error"),
        JOB_RESERVATION_LOST("job.reservation_lost"),
        JOB_FAILED_ATTEMPT("job.failed.attempt"),
        JOB_MISSING_CONSUMER("job.missing_consumer"),
        FAILED_JOB_LOG_ERROR("failed_job.log.error"),
        HOOK_ERROR("hook.error"),
        LISTENER_ERROR("listener.error"),
        INTERCEPTOR_ERROR("interceptor.error"),
        DISPATCH_UNIQUE_CONFLICT("dispatch.unique_conflict"),
        LOCK_RELEASE_ERROR("lock.release.error"),
        DISPATCH_ERROR("dispatch.error"),
        DELAY_FORWARD_ERROR("delay.forward_error"),
        WORKER_THREAD_FALLBACK("worker.thread.fallback"),
        SHUTDOWN_ERROR("shutdown.error");

        private final String code;

        Category(String code) {
            this.code = code;
        }

        public String code() {
            return code;
        }
    }

    public static QueueLogEvent ofWorker(Level level,
                                         Category category,
                                         String connectionName,
                                         String queueName,
                                         String message,
                                         Throwable error) {
        return new QueueLogEvent(level, category, connectionName, queueName, null, null, null, 0, message, error, error != null);
    }

    public static QueueLogEvent ofJob(Level level,
                                      Category category,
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
                                        Category category,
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
