package io.github.cevin.jqueue.core.consumer;

import io.github.cevin.jqueue.core.job.JobContext;

/**
 * Laravel-style job middleware allowing cross-cutting concerns (logging, MDC tracing,
 * rate limiting, deduplication, idempotency, locking) to wrap consumer execution.
 */
@FunctionalInterface
public interface JobMiddleware {

    void handle(Object payload, JobContext context, Next next) throws Exception;

    @FunctionalInterface
    interface Next {
        void proceed() throws Exception;
    }
}
