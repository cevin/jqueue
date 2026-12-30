package io.github.cevin.jqueue.core.job;

import io.github.cevin.jqueue.core.queue.Queue;

import java.time.Duration;
import java.util.Objects;

/**
 * Base template implementation of {@link Job} with state flags and protected hooks.
 */
public abstract class AbstractJob implements Job {

    private final String jobId;
    private final String queue;
    private final String connectionName;
    private final String rawBody;
    private final JobPayload payload;
    private boolean deleted;
    private boolean released;
    private boolean failed;
    private Throwable failure;

    protected AbstractJob(String jobId,
                          String queue,
                          String connectionName,
                          String rawBody,
                          JobPayload payload) {

        this.jobId = Objects.requireNonNull(jobId, "jobId must not be null");
        this.queue = Objects.requireNonNull(queue, "queue must not be null");
        this.connectionName = Objects.requireNonNull(connectionName, "connectionName must not be null");
        this.rawBody = rawBody;
        this.payload = Objects.requireNonNull(payload, "payload must not be null");

    }

    @Override
    public String getJobId() {
        return jobId;
    }

    @Override
    public String getQueue() {
        return queue;
    }

    @Override
    public String getConnectionName() {
        return connectionName;
    }

    @Override
    public String getRawBody() {
        return rawBody;
    }

    @Override
    public JobPayload getPayload() {
        return payload;
    }

    @Override
    public Integer maxTries() {
        return payload.getMaxTries();
    }

    @Override
    public long backoffSeconds() {
        return payload.getBackoffSeconds();
    }

    @Override
    public long timeoutSeconds() {
        return payload.getTimeoutSeconds();
    }

    @Override
    public void delete() {

        if (!deleted) {
            doDelete();
            deleted = true;
        }

    }

    @Override
    public void release(Duration delay) {

        Duration effective = (delay == null || delay.isNegative()) ? Duration.ZERO : delay;

        if (!released && !deleted) {
            doRelease(effective);
            released = true;
        }

    }

    @Override
    public void fail(Throwable exception) {

        if (!failed) {
            failure = exception;
            failed = true;
            doFail(exception);
            delete();
        }

    }

    @Override
    public boolean isDeleted() {
        return deleted;
    }

    @Override
    public boolean isReleased() {
        return released;
    }

    @Override
    public boolean hasFailed() {
        return failed;
    }

    @Override
    public Throwable failureCause() {
        return failure;
    }

    protected abstract void doDelete();

    protected abstract void doRelease(Duration delay);

    protected void doFail(Throwable exception) {
        // Hook for driver-specific failure handling before deletion
    }
}
