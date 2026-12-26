package io.github.cevin.jqueue.core.admin;

import io.github.cevin.jqueue.core.failed.FailedJobRecord;
import io.github.cevin.jqueue.core.flow.JobBatch;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.worker.QueueWorker;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Default {@link QueueAdmin} implementation backed by {@link QueueManager},
 * {@link FailedJobProvider}, and {@link JobBatchRepository}.
 */
public class DefaultQueueAdmin implements QueueAdmin {

    private final QueueManager queueManager;

    public DefaultQueueAdmin(QueueManager queueManager) {
        this.queueManager = Objects.requireNonNull(queueManager, "queueManager must not be null");
    }

    @Override
    public String getDefaultConnection() {
        return queueManager.getDefaultConnection();
    }

    @Override
    public Set<String> listConnections() {
        return queueManager.getConnectionNames();
    }

    @Override
    public Set<String> listConsumers() {
        return queueManager.getConsumerRegistry().all().keySet();
    }

    @Override
    public QueueSizeSnapshot getQueueSize(String connectionName, String queueName) {

        String conn = (connectionName == null || connectionName.isBlank())
                ? queueManager.getDefaultConnection() : connectionName;
        Queue queue = queueManager.connection(conn);
        String q = (queueName == null || queueName.isBlank()) ? queue.getDefaultQueue() : queueName;
        QueueConnectionConfig cfg = queueManager.getConnectionConfig(conn);
        String driver = cfg != null ? cfg.getDriver() : conn;
        return new QueueSizeSnapshot(conn, driver, q, queue.size(q));

    }

    @Override
    public List<QueueSizeSnapshot> getWorkerQueueSizes() {

        List<QueueSizeSnapshot> out = new ArrayList<>();

        for (QueueWorker worker : queueManager.getManagedWorkers()) {
            out.add(getQueueSize(worker.getConnectionName(), worker.getQueueName()));
        }

        return out;

    }

    @Override
    public List<WorkerSnapshot> getWorkerSnapshots() {

        List<WorkerSnapshot> out = new ArrayList<>();

        for (QueueWorker worker : queueManager.getManagedWorkers()) {
            out.add(worker.snapshot());
        }

        return out;

    }

    @Override
    public boolean pauseWorker(String connectionName, String queueName) {

        return findWorker(connectionName, queueName).map(w -> {
            w.pause();
            return true;
        }).orElse(false);

    }

    @Override
    public boolean resumeWorker(String connectionName, String queueName) {

        return findWorker(connectionName, queueName).map(w -> {
            w.resume();
            return true;
        }).orElse(false);

    }

    @Override
    public boolean stopWorker(String connectionName, String queueName) {

        return findWorker(connectionName, queueName).map(w -> {
            w.stop();
            return true;
        }).orElse(false);

    }

    private Optional<QueueWorker> findWorker(String connectionName, String queueName) {

        return queueManager.getManagedWorkers().stream()
                .filter(w -> Objects.equals(w.getConnectionName(), connectionName)
                        && Objects.equals(w.getQueueName(), queueName))
                .findFirst();

    }

    @Override
    public List<FailedJobRecord> listFailedJobs() {
        return queueManager.getFailedJobProvider().all();
    }

    @Override
    public Optional<FailedJobRecord> findFailedJob(String failedJobId) {
        return queueManager.getFailedJobProvider().find(failedJobId);
    }

    @Override
    public boolean retryFailedJob(String failedJobId) {

        Optional<FailedJobRecord> recordOpt = queueManager.getFailedJobProvider().find(failedJobId);

        if (recordOpt.isEmpty()) {
            return false;
        }

        FailedJobRecord record = recordOpt.get();
        Queue queue = queueManager.connection(record.connection());
        queue.pushRaw(record.queue(), record.payload());
        queueManager.getFailedJobProvider().forget(failedJobId);
        return true;

    }

    @Override
    public int retryAllFailedJobs() {

        int count = 0;

        for (FailedJobRecord record : new ArrayList<>(queueManager.getFailedJobProvider().all())) {
            if (retryFailedJob(record.id())) {
                count++;
            }
        }

        return count;

    }

    @Override
    public boolean forgetFailedJob(String failedJobId) {
        return queueManager.getFailedJobProvider().forget(failedJobId);
    }

    @Override
    public void flushFailedJobs() {
        queueManager.getFailedJobProvider().flush();
    }

    @Override
    public List<JobBatch> listBatches() {
        return queueManager.getBatchRepository().all();
    }

    @Override
    public Optional<JobBatch> findBatch(String batchId) {
        return queueManager.getBatchRepository().find(batchId);
    }

    @Override
    public Optional<JobBatch> cancelBatch(String batchId) {
        return Optional.ofNullable(queueManager.getBatchRepository().cancel(batchId));
    }
}
