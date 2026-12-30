package io.github.cevin.jqueue.core.job;

import java.time.Duration;

/**
 * Contract representing a single queued job instance returned by a queue driver.
 * Mirrors Laravel's Illuminate\Contracts\Queue\Job.
 */
public interface Job {

    String getJobId();

    String getQueue();

    String getConnectionName();

    String getRawBody();

    JobPayload getPayload();

    int attempts();

    Integer maxTries();

    long backoffSeconds();

    long timeoutSeconds();

    void delete();

    void release(Duration delay);

    default void release() {
        release(Duration.ZERO);
    }

    void fail(Throwable exception);

    boolean isDeleted();

    boolean isReleased();

    boolean hasFailed();

    default Throwable failureCause() {
        return null;
    }
}
