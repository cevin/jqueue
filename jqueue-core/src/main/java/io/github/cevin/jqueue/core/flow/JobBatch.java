package io.github.cevin.jqueue.core.flow;

import java.time.Instant;
import java.util.List;

/**
 * Snapshot representing the live status and progress of a job batch.
 * Mirrors Laravel's {@code Illuminate\Bus\Batch}.
 */
public record JobBatch(
        String id,
        String name,
        int totalJobs,
        int pendingJobs,
        int failedJobs,
        boolean cancelled,
        boolean finished,
        List<String> failedJobIds,
        Instant createdAt,
        Instant finishedAt,
        String thenHandler,
        String catchHandler,
        String finallyHandler,
        String callbackConnection,
        String callbackQueue
) {

    public int processedJobs() {
        return Math.max(0, totalJobs - pendingJobs);
    }

    public int progressPercent() {

        if (totalJobs <= 0) {
            return 100;
        }

        return Math.min(100, (int) Math.round(processedJobs() * 100.0 / totalJobs));

    }

}
