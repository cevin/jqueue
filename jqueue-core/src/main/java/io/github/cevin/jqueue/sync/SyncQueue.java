package io.github.cevin.jqueue.sync;

import io.github.cevin.jqueue.core.queue.Queue;

import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.worker.WorkerListener;

import java.time.Duration;
import java.util.Optional;

/**
 * Synchronous queue adapter mirroring Laravel's SyncQueue.
 * Executes jobs immediately on the caller thread, ideal for local dev and unit tests.
 */
public class SyncQueue extends AbstractQueue {

    private final QueueManager queueManager;

    public SyncQueue(String connectionName, String defaultQueue, QueueManager queueManager) {

        super(connectionName, defaultQueue, queueManager.getSerializer());
        this.queueManager = queueManager;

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
        // Sync queue runs immediately without blocking the caller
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

        SyncJob job = new SyncJob(payload.getId(), queue, getConnectionName(), rawBody, payload, 1);
        JobContext context = new JobContext(job, queueManager);
        Optional<QueueConsumer<?>> consumerOpt = queueManager.getConsumerRegistry().resolve(payload);

        if (consumerOpt.isEmpty()) {
            QueueException ex = new QueueException("No consumer registered for handler: " + payload.getHandler());
            queueManager.getFailedJobProvider().log(getConnectionName(), queue, rawBody, ex);
            job.fail(ex);
            notifyFailed(job, ex);
            throw ex;
        }

        QueueConsumer<?> consumer = consumerOpt.get();
        notifyBefore(job);

        try {

            queueManager.getConsumerRegistry().invoke(consumer, job, context);

            if (!job.isDeleted() && !job.isReleased() && !job.hasFailed()) {
                job.delete();
            }

            if (!job.isReleased() && !job.hasFailed()) {
                queueManager.getConsumerRegistry().notifySuccess(consumer, job, context);
            }

            notifyAfter(job);

        } catch (Throwable ex) {
            queueManager.getConsumerRegistry().notifyException(consumer, job, context, ex);
            notifyException(job, ex);

            if (job.isDeleted() && !job.hasFailed()) {
                return;
            }

            queueManager.getFailedJobProvider().log(getConnectionName(), queue, rawBody, ex);
            queueManager.getConsumerRegistry().notifyFailed(consumer, job, context, ex);
            job.fail(ex);
            notifyFailed(job, ex);

            if (ex instanceof RuntimeException re) {
                throw re;
            }

            throw new QueueException("Sync job execution failed: " + payload.getId(), ex);
        }

    }

    private void notifyBefore(Job job) {

        for (WorkerListener listener : queueManager.getWorkerListeners()) {
            listener.beforeProcess(job);
        }

    }

    private void notifyAfter(Job job) {

        for (WorkerListener listener : queueManager.getWorkerListeners()) {
            listener.afterProcess(job);
        }

    }

    private void notifyException(Job job, Throwable ex) {

        for (WorkerListener listener : queueManager.getWorkerListeners()) {
            listener.onException(job, ex);
        }

    }

    private void notifyFailed(Job job, Throwable ex) {

        for (WorkerListener listener : queueManager.getWorkerListeners()) {
            listener.onFailed(job, ex);
        }

    }
}
