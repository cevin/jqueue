package io.github.cevin.jqueue.core;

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
