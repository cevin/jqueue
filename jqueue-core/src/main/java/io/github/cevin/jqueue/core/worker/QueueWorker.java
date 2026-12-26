package io.github.cevin.jqueue.core.worker;

import io.github.cevin.jqueue.core.admin.WorkerSnapshot;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.event.QueueEvent;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.event.QueueLogEvent;
import io.github.cevin.jqueue.core.flow.JobBatchDispatcher;
import io.github.cevin.jqueue.core.flow.JobChain;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Worker daemon mirroring Laravel's Illuminate\Queue\Worker.
 * All processing steps are encapsulated in protected template methods so users can
 * subclass and replace specific steps (retry policy, exception handling, consumer lookup,
 * lifecycle hooks, sleep strategy) via {@link QueueManager#setWorkerFactory(WorkerFactory)}.
 */
public class QueueWorker implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(QueueWorker.class);

    // Worker binding & execution options
    private final QueueManager queueManager;
    private final String connectionName;
    private final String queueName;
    private final WorkerOptions options;

    // Lifecycle & concurrency guard (ReentrantLock avoids virtual-thread monitor pinning on JDK 21-23)
    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean paused = new AtomicBoolean(false);
    private ExecutorService executor;
    private boolean executorShutdownManaged = true;

    // Runtime metrics for QueueAdmin snapshots
    private final AtomicInteger activeJobs = new AtomicInteger(0);
    private final AtomicInteger processedJobs = new AtomicInteger(0);
    private final AtomicInteger failedJobs = new AtomicInteger(0);
    private volatile Instant startedAt;
    private volatile Instant lastProcessedAt;
    private volatile String lastError;

    public QueueWorker(QueueManager queueManager,
                       String connectionName,
                       String queueName,
                       WorkerOptions options) {

        this.queueManager = Objects.requireNonNull(queueManager, "queueManager must not be null");
        this.connectionName = (connectionName == null || connectionName.isBlank())
                ? queueManager.getDefaultConnection() : connectionName;
        this.queueName = queueName;
        this.options = options == null ? WorkerOptions.defaults() : options;

    }

    public QueueManager getQueueManager() {
        return queueManager;
    }

    public String getConnectionName() {
        return connectionName;
    }

    public String getQueueName() {
        return queueName;
    }

    public WorkerOptions getOptions() {
        return options;
    }

    public boolean isRunning() {
        return running.get();
    }

    public boolean isPaused() {
        return paused.get();
    }

    public void pause() {
        paused.set(true);
    }

    public void resume() {
        paused.set(false);
    }

    public int getActiveJobs() {
        return activeJobs.get();
    }

    public int getProcessedJobs() {
        return processedJobs.get();
    }

    public int getFailedJobs() {
        return failedJobs.get();
    }

    public WorkerSnapshot snapshot() {

        return new WorkerSnapshot(
                connectionName,
                (queueName == null || queueName.isBlank()) ? "default" : queueName,
                running.get(),
                paused.get(),
                options.getConcurrency(),
                activeJobs.get(),
                processedJobs.get(),
                failedJobs.get(),
                startedAt,
                lastProcessedAt,
                lastError
        );

    }

    public void start() {

        lifecycleLock.lock();

        try {

            if (!running.compareAndSet(false, true)) {
                return;
            }

            startedAt = Instant.now();
            int concurrency = options.getConcurrency();
            String resolvedQueue = resolveQueueName();

            WorkerExecutorFactory executorFactory = queueManager.getWorkerExecutorFactory();
            executor = executorFactory.create(connectionName, resolvedQueue, concurrency);
            executorShutdownManaged = executorFactory.isShutdownManaged();

            for (int i = 0; i < concurrency; i++) {
                executor.submit(() -> runLoop());
            }

            String connName = connectionName;

            for (QueueInterceptor interceptor : snapshotInterceptors()) {
                try {
                    interceptor.onWorkerStarting(connName, resolvedQueue);
                } catch (Throwable ex) {
                    emitLog(QueueLogEvent.ofWorker(
                            QueueLogEvent.Level.ERROR,
                            "interceptor.error",
                            connName,
                            resolvedQueue,
                            "Error in QueueInterceptor.onWorkerStarting: " + ex.getMessage(),
                            ex
                    ));
                }
            }
        } finally {
            lifecycleLock.unlock();
        }

    }

    public void runLoop() {

        while (running.get() && !Thread.currentThread().isInterrupted()) {
            if (paused.get()) {
                sleepWhenEmpty();
                continue;
            }

            if (options.getMaxJobs() > 0 && processedJobs.get() >= options.getMaxJobs()) {
                running.set(false);
                break;
            }

            boolean processed = false;

            try {
                processed = runNextJob();
            } catch (Throwable ex) {
                handleWorkerLoopError(ex);
                sleepWhenEmpty();
                continue;
            }

            if (!processed) {
                sleepWhenEmpty();
            }
        }

    }

    /**
     * Called when an unexpected error escapes {@link #runNextJob()} (e.g. transient broker disconnect
     * or corrupt payload). Subclasses can override for alerting or circuit-breaking, but must never
     * allow the worker loop to crash unexpectedly.
     */
    protected void handleWorkerLoopError(Throwable ex) {

        lastError = ex.getMessage();
        emitLog(QueueLogEvent.ofWorker(
                QueueLogEvent.Level.ERROR,
                "worker.loop.error",
                connectionName,
                queueName,
                "Worker error on connection '" + connectionName + "' queue '" + queueName
                        + "' (worker stays alive): " + ex.getMessage(),
                ex
        ));

        for (QueueInterceptor interceptor : snapshotInterceptors()) {
            try {
                interceptor.onWorkerError(connectionName, queueName, ex);
            } catch (Throwable hookEx) {
                emitLog(QueueLogEvent.ofWorker(
                        QueueLogEvent.Level.ERROR,
                        "interceptor.error",
                        connectionName,
                        queueName,
                        "Error in QueueInterceptor.onWorkerError: " + hookEx.getMessage(),
                        hookEx
                ));
            }
        }

    }

    /**
     * Pops and processes a single job if available.
     *
     * @return true if a job was popped and processed, false if the queue was empty
     */
    public boolean runNextJob() {

        Queue queue = queueManager.connection(connectionName);
        String targetQueue = resolveQueueName(queue);
        Job job = popNextJob(queue, targetQueue);

        if (job == null) {
            return false;
        }

        processJob(job);
        processedJobs.incrementAndGet();
        return true;

    }

    protected String resolveQueueName() {

        Queue queue = queueManager.connection(connectionName);
        return resolveQueueName(queue);

    }

    protected String resolveQueueName(Queue queue) {
        return (queueName == null || queueName.isBlank()) ? queue.getDefaultQueue() : queueName;
    }

    protected Job popNextJob(Queue queue, String targetQueue) {
        return queue.pop(targetQueue);
    }

    protected void processJob(Job job) {

        String traceIdKey = queueManager.getTraceIdKey();
        String previousTraceId = org.slf4j.MDC.get(traceIdKey);
        String jobTraceId = job.getPayload().getTraceId();

        if (jobTraceId != null && !jobTraceId.isBlank()) {
            org.slf4j.MDC.put(traceIdKey, jobTraceId);
        }

        try {
            doProcessJob(job);
        } finally {
            if (previousTraceId == null) {
                org.slf4j.MDC.remove(traceIdKey);
            } else {
                org.slf4j.MDC.put(traceIdKey, previousTraceId);
            }
        }

    }

    private void doProcessJob(Job job) {

        notifyInterceptors(QueueEvent.ofJob(QueueEvent.EventType.JOB_RECEIVED, job, Duration.ZERO, Duration.ZERO, null));
        JobContext context = createJobContext(job);
        Optional<QueueConsumer<?>> consumerOpt = resolveConsumer(job);

        if (consumerOpt.isEmpty()) {
            QueueException ex = new QueueException("No consumer registered for handler: "
                    + job.getPayload().getHandler() + " on queue: " + job.getQueue());
            handleMissingConsumer(job, ex);
            return;
        }

        QueueConsumer<?> consumer = consumerOpt.get();
        beforeProcess(job);
        notifyInterceptors(QueueEvent.ofJob(QueueEvent.EventType.JOB_STARTING, job, Duration.ZERO, Duration.ZERO, null));
        long startNanos = System.nanoTime();
        activeJobs.incrementAndGet();

        try {

            queueManager.getConsumerRegistry().invoke(consumer, job, context);

            if (!job.isDeleted() && !job.isReleased() && !job.hasFailed()) {
                job.delete();
            }

            Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);
            lastProcessedAt = Instant.now();

            if (!job.isReleased() && !job.hasFailed()) {
                releaseUniqueLockIfPresent(job);

                try {
                    queueManager.getConsumerRegistry().notifySuccess(consumer, job, context);
                } catch (Exception hookEx) {
                    emitJobLog(QueueLogEvent.Level.ERROR, "hook.error", job,
                            "Error in consumer onSuccess hook for job " + job.getJobId() + ": " + hookEx.getMessage(),
                            hookEx);
                }
                notifyInterceptors(QueueEvent.ofJob(QueueEvent.EventType.JOB_SUCCEEDED, job, Duration.ZERO, elapsed, null));
                JobChain.advanceOnSuccess(queueManager, job);
                JobBatchDispatcher.recordSuccess(queueManager, job);
            }

            afterProcess(job);
        } catch (Throwable ex) {
            lastError = ex.getMessage();
            handleJobException(job, consumer, context, ex, Duration.ofNanos(System.nanoTime() - startNanos));
        } finally {
            activeJobs.decrementAndGet();
        }

    }

    private void releaseUniqueLockIfPresent(Job job) {

        String lockKey = job.getPayload().getMetadata().get("_jqueue_unique_lock");

        if (lockKey != null && !lockKey.isBlank()) {
            queueManager.getJobLockProvider().release(lockKey);
        }

    }

    protected JobContext createJobContext(Job job) {
        return new JobContext(job, queueManager);
    }

    protected Optional<QueueConsumer<?>> resolveConsumer(Job job) {
        return queueManager.getConsumerRegistry().resolve(job.getPayload());
    }

    protected void handleMissingConsumer(Job job, QueueException ex) {

        emitJobLog(QueueLogEvent.Level.ERROR, "job.missing_consumer", job,
                "Missing consumer for job " + job.getJobId() + " on queue " + job.getQueue() + ": " + ex.getMessage(),
                null);
        notifyException(job, ex);
        markJobAsFailed(job, null, null, ex);

    }

    protected void handleJobException(Job job, QueueConsumer<?> consumer, JobContext context, Throwable ex) {
        handleJobException(job, consumer, context, ex, Duration.ZERO);
    }

    protected void handleJobException(Job job,
                                      QueueConsumer<?> consumer,
                                      JobContext context,
                                      Throwable ex,
                                      Duration elapsed) {

        int maxTries = resolveMaxTries(job, consumer);
        emitJobLog(QueueLogEvent.Level.WARN, "job.failed.attempt", job,
                "Job " + job.getJobId() + " [traceId=" + job.getPayload().getTraceId()
                        + "] failed on attempt " + job.attempts() + "/" + maxTries + ": " + ex.getMessage(),
                ex);

        // Let the consumer autonomously handle the exception (e.g. delete/ignore, fail fast, or release with custom delay)
        if (consumer != null) {
            try {
                queueManager.getConsumerRegistry().notifyException(consumer, job, context, ex);
            } catch (Exception hookEx) {
                emitJobLog(QueueLogEvent.Level.ERROR, "hook.error", job,
                        "Error in consumer onException hook for job " + job.getJobId() + ": " + hookEx.getMessage(),
                        hookEx);
            }
        }

        notifyException(job, ex);
        notifyInterceptors(QueueEvent.ofJob(QueueEvent.EventType.JOB_EXCEPTION, job, Duration.ZERO, elapsed, ex));

        if (job.hasFailed()) {
            // Consumer explicitly called context.fail(ex)
            recordFailedJob(job, consumer, context, ex);
            return;
        }

        if (job.isDeleted()) {
            // Consumer explicitly ignored/deleted the job
            return;
        }

        if (job.isReleased()) {
            // Consumer explicitly scheduled a custom retry release
            return;
        }

        boolean deadlinePassed = isRetryDeadlinePassed(consumer, context);
        boolean retryable = consumer == null || consumer.shouldRetry(ex, job.attempts());

        if (!retryable || deadlinePassed || job.attempts() >= maxTries) {
            markJobAsFailed(job, consumer, context, ex);
        } else {
            Duration retryDelay = calculateRetryDelay(job, consumer, ex);
            notifyInterceptors(QueueEvent.ofJob(QueueEvent.EventType.JOB_RETRYING, job, retryDelay, elapsed, ex));
            job.release(retryDelay);
        }

    }

    protected boolean isRetryDeadlinePassed(QueueConsumer<?> consumer, JobContext context) {

        if (consumer == null) {
            return false;
        }

        Instant deadline = consumer.retryUntil(context);
        return deadline != null && !Instant.now().isBefore(deadline);

    }

    protected int resolveMaxTries(Job job, QueueConsumer<?> consumer) {

        if (job.maxTries() > 0) {
            return job.maxTries();
        }

        if (consumer != null && consumer.maxTries() > 0) {
            return consumer.maxTries();
        }

        return options.getMaxTries();

    }

    protected Duration calculateRetryDelay(Job job, QueueConsumer<?> consumer) {
        return calculateRetryDelay(job, consumer, null);
    }

    protected Duration calculateRetryDelay(Job job, QueueConsumer<?> consumer, Throwable ex) {

        if (consumer != null) {
            Duration consumerDelay = consumer.retryBackoff(job.attempts(), ex);

            if (consumerDelay != null && !consumerDelay.isZero() && !consumerDelay.isNegative()) {
                return applyExponentialIfEnabled(job, consumerDelay, !consumer.backoffSchedule().isEmpty());
            }
        }

        Duration base = job.backoffSeconds() > 0
                ? Duration.ofSeconds(job.backoffSeconds())
                : options.getBackoff();
        return applyExponentialIfEnabled(job, base, false);

    }

    private Duration applyExponentialIfEnabled(Job job, Duration base, boolean explicitSchedule) {

        if (base == null || base.isZero() || base.isNegative() || explicitSchedule || !options.isExponentialBackoff()) {
            return base == null ? Duration.ZERO : base;
        }

        long multiplier = 1L << Math.min(10, Math.max(0, job.attempts() - 1));
        return base.multipliedBy(multiplier);

    }

    protected void markJobAsFailed(Job job, QueueConsumer<?> consumer, JobContext context, Throwable ex) {

        recordFailedJob(job, consumer, context, ex);
        job.fail(ex);

    }

    private void recordFailedJob(Job job, QueueConsumer<?> consumer, JobContext context, Throwable ex) {

        failedJobs.incrementAndGet();
        releaseUniqueLockIfPresent(job);

        try {

            queueManager.getFailedJobProvider().log(
                    job.getConnectionName(),
                    job.getQueue(),
                    job.getRawBody(),
                    ex
            );
        } catch (Exception logEx) {
            emitJobLog(QueueLogEvent.Level.ERROR, "failed_job.log.error", job,
                    "Failed to record failed job " + job.getJobId() + ": " + logEx.getMessage(),
                    logEx);
        }

        if (consumer != null) {
            try {
                queueManager.getConsumerRegistry().notifyFailed(consumer, job, context, ex);
            } catch (Exception hookEx) {
                emitJobLog(QueueLogEvent.Level.ERROR, "hook.error", job,
                        "Error in consumer onFailed hook for job " + job.getJobId() + ": " + hookEx.getMessage(),
                        hookEx);
            }
        }

        notifyFailed(job, ex);
        notifyInterceptors(QueueEvent.ofJob(QueueEvent.EventType.JOB_FAILED, job, Duration.ZERO, Duration.ZERO, ex));
        JobChain.notifyCatchOnFailure(queueManager, job, ex);
        JobBatchDispatcher.recordFailure(queueManager, job);

    }

    protected void beforeProcess(Job job) {

        for (WorkerListener listener : snapshotListeners()) {
            try {
                listener.beforeProcess(job);
            } catch (Throwable ex) {
                emitJobLog(QueueLogEvent.Level.ERROR, "listener.error", job,
                        "Error in WorkerListener.beforeProcess for job " + job.getJobId() + ": " + ex.getMessage(),
                        ex);
            }
        }

    }

    protected void afterProcess(Job job) {

        for (WorkerListener listener : snapshotListeners()) {
            try {
                listener.afterProcess(job);
            } catch (Throwable ex) {
                emitJobLog(QueueLogEvent.Level.ERROR, "listener.error", job,
                        "Error in WorkerListener.afterProcess for job " + job.getJobId() + ": " + ex.getMessage(),
                        ex);
            }
        }

    }

    protected void notifyException(Job job, Throwable ex) {

        for (WorkerListener listener : snapshotListeners()) {
            try {
                listener.onException(job, ex);
            } catch (Throwable hookEx) {
                emitJobLog(QueueLogEvent.Level.ERROR, "listener.error", job,
                        "Error in WorkerListener.onException for job " + job.getJobId() + ": " + hookEx.getMessage(),
                        hookEx);
            }
        }

    }

    protected void notifyFailed(Job job, Throwable ex) {

        for (WorkerListener listener : snapshotListeners()) {
            try {
                listener.onFailed(job, ex);
            } catch (Throwable hookEx) {
                emitJobLog(QueueLogEvent.Level.ERROR, "listener.error", job,
                        "Error in WorkerListener.onFailed for job " + job.getJobId() + ": " + hookEx.getMessage(),
                        hookEx);
            }
        }

    }

    private List<WorkerListener> snapshotListeners() {

        List<WorkerListener> listeners = queueManager.getWorkerListeners();
        return listeners.isEmpty() ? List.of() : new ArrayList<>(listeners);

    }

    private List<QueueInterceptor> snapshotInterceptors() {

        List<QueueInterceptor> list = queueManager.getInterceptors();
        return list.isEmpty() ? List.of() : new ArrayList<>(list);

    }

    private void notifyInterceptors(QueueEvent event) {

        for (QueueInterceptor interceptor : snapshotInterceptors()) {
            try {

                switch (event.type()) {
                    case JOB_RECEIVED -> interceptor.onJobReceived(event);
                    case JOB_STARTING -> interceptor.onJobStarting(event);
                    case JOB_SUCCEEDED -> interceptor.onJobSucceeded(event);
                    case JOB_EXCEPTION -> interceptor.onJobException(event);
                    case JOB_RETRYING -> interceptor.onJobRetrying(event);
                    case JOB_FAILED -> interceptor.onJobFailed(event);
                    default -> {
                    }
                }
            } catch (Throwable ex) {
                emitLog(new QueueLogEvent(
                        QueueLogEvent.Level.ERROR,
                        "interceptor.error",
                        event.connectionName(),
                        event.queueName(),
                        event.jobId(),
                        event.handlerName(),
                        event.traceId(),
                        event.attempts(),
                        "Error in QueueInterceptor for event " + event.type() + " job " + event.jobId()
                                + ": " + ex.getMessage(),
                        ex
                ));
            }
        }

    }

    protected void sleepWhenEmpty() {

        long millis = options.getSleep().toMillis();

        if (millis <= 0) {
            return;
        }

        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

    }

    public void stop() {

        lifecycleLock.lock();

        try {

            if (!running.getAndSet(false) && executor == null) {
                return;
            }

            String resolvedQueue = queueName == null || queueName.isBlank() ? "default" : queueName;

            for (QueueInterceptor interceptor : snapshotInterceptors()) {
                try {
                    interceptor.onWorkerStopping(connectionName, resolvedQueue);
                } catch (Throwable ex) {
                    emitLog(QueueLogEvent.ofWorker(
                            QueueLogEvent.Level.ERROR,
                            "interceptor.error",
                            connectionName,
                            resolvedQueue,
                            "Error in QueueInterceptor.onWorkerStopping: " + ex.getMessage(),
                            ex
                    ));
                }
            }

            if (executor != null) {
                if (executorShutdownManaged) {
                    executor.shutdown();

                    try {

                        if (!executor.awaitTermination(options.getShutdownTimeout().toMillis(), TimeUnit.MILLISECONDS)) {
                            executor.shutdownNow();
                        }
                    } catch (InterruptedException e) {
                        executor.shutdownNow();
                        Thread.currentThread().interrupt();
                    }
                }

                executor = null;
            }

            for (QueueInterceptor interceptor : snapshotInterceptors()) {
                try {
                    interceptor.onWorkerStopped(connectionName, resolvedQueue);
                } catch (Throwable ex) {
                    emitLog(QueueLogEvent.ofWorker(
                            QueueLogEvent.Level.ERROR,
                            "interceptor.error",
                            connectionName,
                            resolvedQueue,
                            "Error in QueueInterceptor.onWorkerStopped: " + ex.getMessage(),
                            ex
                    ));
                }
            }
        } finally {
            lifecycleLock.unlock();
        }

    }

    protected void emitJobLog(QueueLogEvent.Level level, String category, Job job, String message, Throwable error) {

        emitLog(new QueueLogEvent(
                level,
                category,
                job.getConnectionName(),
                job.getQueue(),
                job.getJobId(),
                job.getPayload() == null ? null : job.getPayload().getHandler(),
                job.getPayload() == null ? null : job.getPayload().getTraceId(),
                job.attempts(),
                message,
                error
        ));

    }

    /**
     * Routes all internal worker log entries through {@link QueueInterceptor#onLog(QueueLogEvent)}.
     * If any interceptor returns {@code false}, writing to SLF4J is suppressed.
     */
    protected void emitLog(QueueLogEvent event) {

        boolean shouldLog = true;

        for (QueueInterceptor interceptor : snapshotInterceptors()) {
            try {

                if (!interceptor.onLog(event)) {
                    shouldLog = false;
                }
            } catch (Throwable hookEx) {
                log.error("Error in QueueInterceptor.onLog: {}", hookEx.getMessage(), hookEx);
            }
        }

        if (!shouldLog) {
            return;
        }

        switch (event.level()) {
            case DEBUG -> {
                if (event.error() != null) {
                    log.debug(event.message(), event.error());
                } else {
                    log.debug(event.message());
                }
            }
            case INFO -> {
                if (event.error() != null) {
                    log.info(event.message(), event.error());
                } else {
                    log.info(event.message());
                }
            }
            case WARN -> {
                if (event.error() != null && !"job.failed.attempt".equals(event.category())) {
                    log.warn(event.message(), event.error());
                } else {
                    log.warn(event.message());
                }
            }
            case ERROR -> {
                if (event.error() != null) {
                    log.error(event.message(), event.error());
                } else {
                    log.error(event.message());
                }
            }
        }

    }

    @Override
    public void close() {
        stop();
    }
}
