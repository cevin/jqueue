package io.github.cevin.jqueue.core;

/**
 * Read-only snapshot of a queue's current pending/delayed/reserved size.
 */
public record QueueSizeSnapshot(
        String connectionName,
        String driver,
        String queueName,
        long size
) {
}
