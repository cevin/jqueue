package io.github.cevin.jqueue.core.job;

import io.github.cevin.jqueue.core.QueueException;

/**
 * Outcome returned by {@code Queue.push}, {@code Queue.later}, and {@code QueueDispatcher.send}.
 * <p>
 * Never forces callers to guess between {@code null} and thrown exceptions:
 * <ul>
 *     <li>If the job was enqueued (even without a broker-generated id), {@link #isSuccess()} is {@code true}.</li>
 *     <li>If the underlying driver/store caught its own error and returned {@code null},
 *     {@link #isSuccess()} is {@code false} and {@link #hasException()} is {@code false}.</li>
 *     <li>If an exception escaped the push/insert, it is captured so {@link #isSuccess()} is {@code false},
 *     {@link #hasException()} is {@code true}, and {@link #exception()} returns the cause.</li>
 * </ul>
 */
public record DispatchResult(
        Status status,
        String jobId,
        String connectionName,
        String queueName,
        String handlerName,
        String traceId,
        Throwable exception
) {

    public enum Status {
        ENQUEUED,
        LOCKED,
        CANCELLED,
        DEFERRED,
        FAILED
    }

    public boolean isSuccess() {
        return status == Status.ENQUEUED;
    }

    public boolean hasException() {
        return exception != null;
    }

    public boolean isDeferred() {
        return status == Status.DEFERRED;
    }

    public String jobIdOrThrow() {

        if (isSuccess()) {
            return jobId;
        }

        throw toFailureException();

    }

    /**
     * Converts a non-success result into a {@link RuntimeException}, rethrowing an existing
     * {@link RuntimeException} cause directly or wrapping checked errors and status-only
     * failures in {@link QueueException}.
     */
    public RuntimeException toFailureException() {

        if (exception != null) {
            if (exception instanceof RuntimeException re) {
                return re;
            }

            return new QueueException("Job dispatch failed with status " + status, exception);
        }

        return new QueueException("Job dispatch did not succeed, status=" + status);

    }

    public static DispatchResult success(String jobId,
                                         String connectionName,
                                         String queueName,
                                         String handlerName,
                                         String traceId) {

        String normalizedId = (jobId == null || jobId.isEmpty()) ? null : jobId;
        return new DispatchResult(Status.ENQUEUED, normalizedId, connectionName, queueName, handlerName, traceId, null);

    }

    public static DispatchResult failed(String connectionName,
                                        String queueName,
                                        String handlerName,
                                        String traceId,
                                        Throwable exception) {
        return new DispatchResult(Status.FAILED, null, connectionName, queueName, handlerName, traceId, exception);
    }

    public static DispatchResult locked(String connectionName,
                                        String queueName,
                                        String handlerName,
                                        String traceId) {
        return new DispatchResult(Status.LOCKED, null, connectionName, queueName, handlerName, traceId, null);
    }

    public static DispatchResult cancelled(String connectionName,
                                           String queueName,
                                           String handlerName,
                                           String traceId) {
        return new DispatchResult(Status.CANCELLED, null, connectionName, queueName, handlerName, traceId, null);
    }

    public static DispatchResult deferred(String connectionName,
                                          String queueName,
                                          String handlerName,
                                          String traceId) {
        return new DispatchResult(Status.DEFERRED, null, connectionName, queueName, handlerName, traceId, null);
    }
}
