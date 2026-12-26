package io.github.cevin.jqueue.core.queue;

import io.github.cevin.jqueue.core.job.DispatchResult;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;
import java.util.List;

/**
 * Core queue adapter contract.
 * Mirrors Laravel's Illuminate\Contracts\Queue\Queue.
 */
public interface Queue extends AutoCloseable {

    String getConnectionName();

    String getDefaultQueue();

    DispatchResult push(String queue, JobPayload payload);

    default DispatchResult push(JobPayload payload) {
        return push(payload.getQueue() != null ? payload.getQueue() : getDefaultQueue(), payload);
    }

    String pushRaw(String queue, String rawPayload);

    DispatchResult later(String queue, Duration delay, JobPayload payload);

    default DispatchResult later(Duration delay, JobPayload payload) {
        return later(payload.getQueue() != null ? payload.getQueue() : getDefaultQueue(), delay, payload);
    }

    default void bulk(String queue, List<JobPayload> payloads) {

        if (payloads == null || payloads.isEmpty()) {
            return;
        }

        for (JobPayload payload : payloads) {
            push(queue, payload);
        }

    }

    Job pop(String queue);

    default Job pop() {
        return pop(getDefaultQueue());
    }

    long size(String queue);

    default long size() {
        return size(getDefaultQueue());
    }

    /**
     * Returns this queue instance cast to a driver-specific subtype (mirrors JDBC {@code Wrapper#unwrap})
     * so callers can invoke driver-specific helper methods without polluting the core contract.
     */
    @SuppressWarnings("unchecked")
    default <T extends Queue> T unwrap(Class<T> driverType) {

        if (driverType.isInstance(this)) {
            return (T) this;
        }

        throw new ClassCastException("Queue of type " + getClass().getName()
                + " cannot be unwrapped to " + driverType.getName());

    }

    @Override
    default void close() {
        // Default no-op
    }
}
