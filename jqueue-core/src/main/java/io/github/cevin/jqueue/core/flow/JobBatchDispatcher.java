package io.github.cevin.jqueue.core.flow;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.QueueManager;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Lightweight batch dispatcher mirroring Laravel's {@code Bus::batch(...)}.
 * Tracks total/pending/failed/progress through {@link JobBatchRepository} and fires
 * optional {@code then}, {@code catch}, and {@code finally} handlers.
 */
public final class JobBatchDispatcher {

    public static final String META_BATCH_ID = "_jqueue_batch_id";

    private record BatchItem(String handler, Object data, String connection, String queue) {
    }

    private final QueueManager queueManager;
    private final List<BatchItem> items = new ArrayList<>();
    private String name = "batch";
    private String connectionName;
    private String queueName;
    private String thenHandler;
    private String catchHandler;
    private String finallyHandler;

    private JobBatchDispatcher(QueueManager queueManager) {
        this.queueManager = Objects.requireNonNull(queueManager, "queueManager must not be null");
    }

    public static JobBatchDispatcher create(QueueManager queueManager) {
        return new JobBatchDispatcher(queueManager);
    }

    public JobBatchDispatcher name(String name) {

        this.name = (name == null || name.isBlank()) ? "batch" : name;
        return this;

    }

    public JobBatchDispatcher add(String handler, Object data) {
        return add(handler, data, null, null);
    }

    public JobBatchDispatcher add(String handler, Object data, String connection, String queue) {

        items.add(new BatchItem(handler, data, connection, queue));
        return this;

    }

    public JobBatchDispatcher onConnection(String connectionName) {

        this.connectionName = connectionName;
        return this;

    }

    public JobBatchDispatcher onQueue(String queueName) {

        this.queueName = queueName;
        return this;

    }

    public JobBatchDispatcher then(String thenHandler) {

        this.thenHandler = thenHandler;
        return this;

    }

    public JobBatchDispatcher onCatch(String catchHandler) {

        this.catchHandler = catchHandler;
        return this;

    }

    public JobBatchDispatcher onFinally(String finallyHandler) {

        this.finallyHandler = finallyHandler;
        return this;

    }

    public JobBatch dispatch() {

        String batchId = UUID.randomUUID().toString();
        JobBatch batch = queueManager.getBatchRepository().create(
                batchId, name, items.size(), thenHandler, catchHandler, finallyHandler, connectionName, queueName
        );

        for (BatchItem item : items) {
            String conn = item.connection() != null && !item.connection().isBlank() ? item.connection() : connectionName;
            String queue = item.queue() != null && !item.queue().isBlank() ? item.queue() : queueName;
            queueManager.dispatcher()
                    .dispatch(item.handler(), item.data())
                    .onConnection(conn)
                    .onQueue(queue)
                    .metadata(META_BATCH_ID, batchId)
                    .send();
        }

        // Inline jobs can already have completed by the time dispatch returns.
        return queueManager.getBatchRepository().find(batchId).orElse(batch);

    }

    public static void recordSuccess(QueueManager manager, Job job) {

        String batchId = job.getPayload().getMetadata().get(META_BATCH_ID);

        if (batchId == null || batchId.isBlank()) {
            return;
        }

        JobBatch batch = manager.getBatchRepository().recordSuccess(batchId);

        if (batch == null || !batch.finished()) {
            return;
        }

        if (batch.failedJobs() == 0 && batch.thenHandler() != null && !batch.thenHandler().isBlank()) {
            manager.dispatcher().dispatch(batch.thenHandler(), batchId)
                    .onConnection(batch.callbackConnection())
                    .onQueue(batch.callbackQueue())
                    .send();
        }

        if (batch.finallyHandler() != null && !batch.finallyHandler().isBlank()) {
            manager.dispatcher().dispatch(batch.finallyHandler(), batchId)
                    .onConnection(batch.callbackConnection())
                    .onQueue(batch.callbackQueue())
                    .send();
        }

    }

    public static void recordFailure(QueueManager manager, Job job) {

        String batchId = job.getPayload().getMetadata().get(META_BATCH_ID);

        if (batchId == null || batchId.isBlank()) {
            return;
        }

        JobBatch batch = manager.getBatchRepository().recordFailure(batchId, job.getJobId());

        if (batch == null) {
            return;
        }

        if (batch.failedJobs() == 1 && batch.catchHandler() != null && !batch.catchHandler().isBlank()) {
            manager.dispatcher().dispatch(batch.catchHandler(), batchId)
                    .onConnection(batch.callbackConnection())
                    .onQueue(batch.callbackQueue())
                    .send();
        }

        if (batch.finished() && batch.finallyHandler() != null && !batch.finallyHandler().isBlank()) {
            manager.dispatcher().dispatch(batch.finallyHandler(), batchId)
                    .onConnection(batch.callbackConnection())
                    .onQueue(batch.callbackQueue())
                    .send();
        }

    }
}
