package io.github.cevin.jqueue.sync;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.worker.QueueWorker;
import io.github.cevin.jqueue.core.worker.WorkerOptions;

import java.time.Duration;

/**
 * Synchronous queue adapter mirroring Laravel's SyncQueue.
 * Executes jobs immediately on the caller thread, ideal for local dev and unit tests.
 */
public class SyncQueue extends AbstractQueue {

    private final SyncWorker worker;

    public SyncQueue(String connectionName, String defaultQueue, QueueManager queueManager) {

        super(connectionName, defaultQueue, queueManager.getSerializer());
        this.worker = new SyncWorker(queueManager, connectionName, getDefaultQueue());

    }

    @Override
    protected String doPush(String queue, JobPayload payload) {

        String raw = serializePayload(payload);
        executeSync(queue, payload, raw);
        return payload.getId();

    }

    @Override
    public String pushRaw(String queue, String rawPayload) {

        String targetQueue = resolveQueue(queue);
        JobPayload payload = deserializePayload(rawPayload);
        executeSync(targetQueue, payload, rawPayload);
        return payload.getId();

    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {
        return doPush(queue, payload);
    }

    @Override
    protected Job doPop(String queue) {
        return null;
    }

    @Override
    public long size(String queue) {
        return 0L;
    }

    protected void executeSync(String queue, JobPayload payload, String rawBody) {
        worker.execute(new SyncJob(payload.getId(), queue, getConnectionName(), rawBody, payload, 1));
    }

    /** Shares the worker lifecycle without starting a polling loop or creating an executor. */
    private static final class SyncWorker extends QueueWorker {

        private SyncWorker(QueueManager manager, String connectionName, String queueName) {
            super(manager, connectionName, queueName, WorkerOptions.defaults());
        }

        private void execute(SyncJob job) {

            processJob(job);
            job.throwIfFailed();

        }

        @Override
        protected void invokeConsumer(QueueConsumer<?> consumer, Job job, JobContext context) throws Exception {

            super.invokeConsumer(consumer, job, context);
            // A consumer may call context.fail(...) and return normally.
            ((SyncJob) job).throwIfFailed();

        }

        @Override
        protected int resolveMaxTries(Job job, QueueConsumer<?> consumer) {
            return 1;
        }

        @Override
        protected boolean releaseUniqueLockOnFailure() {
            // Failed inline pushes return to QueueDispatcher, which releases the acquired lock.
            return false;
        }
    }
}
