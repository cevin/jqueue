package io.github.cevin.jqueue.core.admin;

import io.github.cevin.jqueue.core.failed.FailedJobRecord;
import io.github.cevin.jqueue.core.flow.JobBatch;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Management and monitoring API for inspecting JQueue internal state and performing
 * operational actions (retry/forget/flush failed jobs, pause/resume/stop workers,
 * inspect queue depths, registered consumers, and batch progress).
 * Intentionally UI-free so applications can expose these through their own REST/Actuator/CLI endpoints.
 */
public interface QueueAdmin {

    String getDefaultConnection();

    Set<String> listConnections();

    Set<String> listConsumers();

    QueueSizeSnapshot getQueueSize(String connectionName, String queueName);

    List<QueueSizeSnapshot> getWorkerQueueSizes();

    List<WorkerSnapshot> getWorkerSnapshots();

    boolean pauseWorker(String connectionName, String queueName);

    boolean resumeWorker(String connectionName, String queueName);

    boolean stopWorker(String connectionName, String queueName);

    List<FailedJobRecord> listFailedJobs();

    Optional<FailedJobRecord> findFailedJob(String failedJobId);

    boolean retryFailedJob(String failedJobId);

    int retryAllFailedJobs();

    boolean forgetFailedJob(String failedJobId);

    void flushFailedJobs();

    List<JobBatch> listBatches();

    Optional<JobBatch> findBatch(String batchId);

    Optional<JobBatch> cancelBatch(String batchId);
}
