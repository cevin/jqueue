package io.github.cevin.jqueue.core.flow;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe in-memory {@link JobBatchRepository}.
 */
public class InMemoryJobBatchRepository implements JobBatchRepository {

    private final Map<String, MutableBatch> batches = new ConcurrentHashMap<>();

    @Override
    public JobBatch create(String id,
                           String name,
                           int totalJobs,
                           String thenHandler,
                           String catchHandler,
                           String finallyHandler,
                           String callbackConnection,
                           String callbackQueue) {

        MutableBatch b = new MutableBatch(id, name, totalJobs, thenHandler, catchHandler, finallyHandler,
                callbackConnection, callbackQueue);
        batches.put(id, b);
        return b.snapshot();

    }

    @Override
    public Optional<JobBatch> find(String batchId) {

        MutableBatch b = batches.get(batchId);
        return b == null ? Optional.empty() : Optional.of(b.snapshot());

    }

    @Override
    public List<JobBatch> all() {

        List<JobBatch> out = new ArrayList<>();

        for (MutableBatch b : batches.values()) {
            out.add(b.snapshot());
        }

        return out;

    }

    @Override
    public JobBatch recordSuccess(String batchId) {

        MutableBatch b = batches.get(batchId);

        if (b == null) {
            return null;
        }

        synchronized (b) {
            if (b.pendingJobs > 0) {
                b.pendingJobs--;
            }

            if (b.pendingJobs == 0 && b.finishedAt == null) {
                b.finishedAt = Instant.now();
            }

            return b.snapshot();
        }

    }

    @Override
    public JobBatch recordFailure(String batchId, String jobId) {

        MutableBatch b = batches.get(batchId);

        if (b == null) {
            return null;
        }

        synchronized (b) {
            if (b.pendingJobs > 0) {
                b.pendingJobs--;
            }

            b.failedJobs++;

            if (jobId != null) {
                b.failedJobIds.add(jobId);
            }

            if (b.pendingJobs == 0 && b.finishedAt == null) {
                b.finishedAt = Instant.now();
            }

            return b.snapshot();
        }

    }

    @Override
    public JobBatch cancel(String batchId) {

        MutableBatch b = batches.get(batchId);

        if (b == null) {
            return null;
        }

        synchronized (b) {
            b.cancelled = true;

            if (b.finishedAt == null) {
                b.finishedAt = Instant.now();
            }

            return b.snapshot();
        }

    }

    private static final class MutableBatch {
        final String id;
        final String name;
        final int totalJobs;
        final String thenHandler;
        final String catchHandler;
        final String finallyHandler;
        final String callbackConnection;
        final String callbackQueue;
        final Instant createdAt = Instant.now();
        final List<String> failedJobIds = new ArrayList<>();
        int pendingJobs;
        int failedJobs;
        boolean cancelled;
        Instant finishedAt;

        MutableBatch(String id,
                     String name,
                     int totalJobs,
                     String thenHandler,
                     String catchHandler,
                     String finallyHandler,
                     String callbackConnection,
                     String callbackQueue) {

            this.id = id;
            this.name = name;
            this.totalJobs = Math.max(0, totalJobs);
            this.pendingJobs = this.totalJobs;
            this.thenHandler = thenHandler;
            this.catchHandler = catchHandler;
            this.finallyHandler = finallyHandler;
            this.callbackConnection = callbackConnection;
            this.callbackQueue = callbackQueue;

        }

        synchronized JobBatch snapshot() {
            boolean finished = finishedAt != null || pendingJobs == 0;
            return new JobBatch(
                    id, name, totalJobs, pendingJobs, failedJobs, cancelled, finished,
                    List.copyOf(failedJobIds), createdAt, finishedAt,
                    thenHandler, catchHandler, finallyHandler, callbackConnection, callbackQueue
            );
        }
    }
}
