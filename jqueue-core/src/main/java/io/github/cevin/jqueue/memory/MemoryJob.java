package io.github.cevin.jqueue.memory;

import io.github.cevin.jqueue.core.queue.Queue;

import io.github.cevin.jqueue.core.job.AbstractJob;
import io.github.cevin.jqueue.core.job.JobPayload;

import java.time.Duration;

/**
 * In-memory job entry with reservation/release/delete semantics.
 */
public class MemoryJob extends AbstractJob {

    private final MemoryQueue memoryQueue;
    private final MemoryQueue.Entry entry;

    public MemoryJob(MemoryQueue memoryQueue,
                     MemoryQueue.Entry entry,
                     String queue,
                     String connectionName,
                     JobPayload payload) {

        super(entry.id, queue, connectionName, entry.rawBody, payload);
        this.memoryQueue = memoryQueue;
        this.entry = entry;

    }

    @Override
    public int attempts() {
        return entry.attempts;
    }

    @Override
    protected void doDelete() {
        memoryQueue.deleteEntry(getQueue(), entry);
    }

    @Override
    protected void doRelease(Duration delay) {
        memoryQueue.releaseEntry(getQueue(), entry, delay);
    }
}
