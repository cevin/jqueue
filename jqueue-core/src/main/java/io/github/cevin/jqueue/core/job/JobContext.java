package io.github.cevin.jqueue.core.job;

import io.github.cevin.jqueue.core.QueueManager;

import java.time.Duration;
import java.util.Map;

/**
 * Runtime context passed to a {@link QueueConsumer} during execution.
 */
public class JobContext {

    private final Job job;
    private final QueueManager queueManager;

    public JobContext(Job job) {
        this(job, null);
    }

    public JobContext(Job job, QueueManager queueManager) {

        this.job = job;
        this.queueManager = queueManager;

    }

    public Job getJob() {
        return job;
    }

    public String getJobId() {
        return job.getJobId();
    }

    public String getQueue() {
        return job.getQueue();
    }

    public String getConnectionName() {
        return job.getConnectionName();
    }

    public int attempts() {
        return job.attempts();
    }

    public Integer maxTries() {
        return job.maxTries();
    }

    public Map<String, String> metadata() {
        return job.getPayload().getMetadata();
    }

    public String getTraceId() {
        return job.getPayload().getTraceId();
    }

    public void delete() {
        job.delete();
    }

    public void release() {
        job.release(Duration.ZERO);
    }

    public void release(Duration delay) {
        job.release(delay);
    }

    public void fail(Throwable exception) {
        job.fail(exception);
    }

    public QueueManager getQueueManager() {
        return queueManager;
    }

    /**
     * Resolves a service/bean from the configured container (Spring, Solon, or custom resolver).
     */
    public <T> T getBean(Class<T> type) {

        if (queueManager == null) {
            return null;
        }

        return queueManager.resolveBean(type);

    }
}
