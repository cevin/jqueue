package io.github.cevin.jqueue.core.event;

import io.github.cevin.jqueue.core.queue.Queue;

/**
 * Snapshot of an internal JQueue log entry passed to {@link QueueInterceptor#onLog(QueueLogEvent)}
 * before writing to SLF4J, allowing callers to suppress, sample, rate-limit, or reroute logs
 * based on connection, queue, handler, traceId, attempt, or exception type.
 */
public record QueueLogEvent(
        Level level,
        String category,
        String connection,
        String queue,
        String jobId,
        String handler,
        String traceId,
        int attempt,
        String message,
        Throwable error
) {

    public enum Level {
        DEBUG, INFO, WARN, ERROR
    }

    public static QueueLogEvent ofWorker(Level level,
                                         String category,
                                         String connection,
                                         String queue,
                                         String message,
                                         Throwable error) {
        return new QueueLogEvent(level, category, connection, queue, null, null, null, 0, message, error);
    }

}
