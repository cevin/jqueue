package io.github.cevin.jqueue.core.failed;

import io.github.cevin.jqueue.core.queue.Queue;

import java.time.Instant;

/**
 * Immutable record representing a permanently failed job.
 */
public record FailedJobRecord(
        String id,
        String connection,
        String queue,
        String payload,
        String exception,
        Instant failedAt
) {
}
