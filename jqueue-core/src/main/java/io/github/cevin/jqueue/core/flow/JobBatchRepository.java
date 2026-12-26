package io.github.cevin.jqueue.core.flow;

import java.util.List;
import java.util.Optional;

/**
 * Storage contract for lightweight {@link JobBatch} tracking.
 */
public interface JobBatchRepository {

    JobBatch create(String id,
                    String name,
                    int totalJobs,
                    String thenHandler,
                    String catchHandler,
                    String finallyHandler,
                    String callbackConnection,
                    String callbackQueue);

    Optional<JobBatch> find(String batchId);

    List<JobBatch> all();

    JobBatch recordSuccess(String batchId);

    JobBatch recordFailure(String batchId, String jobId);

    JobBatch cancel(String batchId);
}
