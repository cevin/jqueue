package io.github.cevin.jqueue.core.worker;

import io.github.cevin.jqueue.core.admin.WorkerSnapshot;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.event.QueueEvent;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.event.QueueLogEvent;
import io.github.cevin.jqueue.core.failed.FailedJobProvider;
import io.github.cevin.jqueue.core.failed.JobFailure;
import io.github.cevin.jqueue.core.lock.JobLockProvider;
import io.github.cevin.jqueue.core.flow.JobBatchDispatcher;
import io.github.cevin.jqueue.core.flow.JobChain;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobReservationLostException;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.lock.LockHandle;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;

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
import java.util.function.Consumer;

/**
 * Worker daemon mirroring Laravel's Illuminate\Queue\Worker.
 * All processing steps are encapsulated in protected template methods so users can
 * subclass and replace specific steps (retry policy, exception handling, consumer lookup,
 * lifecycle hooks, sleep strategy) via {@link QueueManager#setWorkerFactory(WorkerFactory)}.
 */
public class QueueWorker implements AutoCloseable {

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

            if (options.isVirtualThreads() && !WorkerExecutorFactory.isVirtualThreadsSupported()) {
                emitLog(QueueLogEvent.ofWorker(
                        QueueLogEvent.Level.WARN,
                        QueueLogEvent.Category.WORKER_THREAD_FALLBACK,
                        connectionName,
                        resolvedQueue,
                        "Virtual threads requested for connection '" + connectionName + "' queue '" + resolvedQueue
                                + "' but are not supported on this JVM; falling back to platform threads",
                        null
                ));
            }

            executor = executorFactory.create(connectionName, resolvedQueue, options);
            executorShutdownManaged = executorFactory.isShutdownManaged();

            for (int i = 0; i < concurrency; i++) {
                executor.submit(() -> runLoop());
            }

            String connName = connectionName;

            runWorkerInterceptorsSafely(resolvedQueue, "onWorkerStarting",
                    interceptor -> interceptor.onWorkerStarting(connName, resolvedQueue));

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
                QueueLogEvent.Category.WORKER_LOOP_ERROR,
                connectionName,
                queueName,
                "Worker error on connection '" + connectionName + "' queue '" + queueName
                        + "' (worker stays alive): " + ex.getMessage(),
                ex
        ));

        runWorkerInterceptorsSafely(queueName, "onWorkerError",
                interceptor -> interceptor.onWorkerError(connectionName, queueName, ex));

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
        } catch (JobReservationLostException ex) {
            emitJobLog(QueueLogEvent.Level.WARN, QueueLogEvent.Category.JOB_RESERVATION_LOST, job, ex.getMessage(), ex, false);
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

        if (job.getPayload().decodingError() != null) {
            handleJobException(job, null, null, job.getPayload().decodingError());
            return;
        }

        JobContext context = createJobContext(job);
        Optional<QueueConsumer<?>> consumerOpt;

        try {
            consumerOpt = resolveConsumer(job);
        } catch (Throwable ex) {
            handleJobException(job, null, context, ex);
            return;
        }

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

            invokeConsumer(consumer, job, context);

            if (job.hasFailed()) {
                recordFailedJob(job, consumer, context, job.failureCause());
                return;
            }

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
                    emitJobLog(QueueLogEvent.Level.ERROR, QueueLogEvent.Category.HOOK_ERROR, job,
                            "Error in consumer onSuccess hook for job " + job.getJobId() + ": " + hookEx.getMessage(),
                            hookEx, true);
                }
                notifyInterceptors(QueueEvent.ofJob(QueueEvent.EventType.JOB_SUCCEEDED, job, Duration.ZERO, elapsed, null));
                JobChain.advanceOnSuccess(queueManager, job);
                JobBatchDispatcher.recordSuccess(queueManager, job);
            }

            afterProcess(job);

        } catch (JobReservationLostException ex) {
            throw ex;
        } catch (Throwable ex) {
            lastError = ex.getMessage();
            handleJobException(job, consumer, context, ex, Duration.ofNanos(System.nanoTime() - startNanos));
        } finally {
            activeJobs.decrementAndGet();
        }

    }

    protected void invokeConsumer(QueueConsumer<?> consumer, Job job, JobContext context) throws Exception {
        queueManager.getConsumerRegistry().invoke(consumer, job, context);
    }

    protected boolean releaseUniqueLockOnFailure() {
        return true;
    }

    private void releaseUniqueLockIfPresent(Job job) {

        LockHandle lock = job.getPayload().getLock();

        if (lock == null) {
            return;
        }

        try {

            JobLockProvider provider = queueManager.locks().provider(job.getConnectionName(), lock.store());

            if (provider == null) {
                throw new QueueException("Missing lock provider for " + job.getConnectionName());
            }

            provider.release(lock.key(), lock.token());

        } catch (Throwable ex) {
            emitJobLog(QueueLogEvent.Level.WARN, QueueLogEvent.Category.LOCK_RELEASE_ERROR, job,
                    "Could not release unique lock " + lock.key(), ex, true);
        }

    }

    protected JobContext createJobContext(Job job) {
        return new JobContext(job, queueManager);
    }

    protected Optional<QueueConsumer<?>> resolveConsumer(Job job) {
        return queueManager.getConsumerRegistry().resolve(job);
    }

    protected void handleMissingConsumer(Job job, QueueException ex) {

        emitJobLog(QueueLogEvent.Level.ERROR, QueueLogEvent.Category.JOB_MISSING_CONSUMER, job,
                "Missing consumer for job " + job.getJobId() + " on queue " + job.getQueue() + ": " + ex.getMessage(),
                null, false);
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
        emitJobLog(QueueLogEvent.Level.WARN, QueueLogEvent.Category.JOB_FAILED_ATTEMPT, job,
                "Job " + job.getJobId() + " [traceId=" + job.getPayload().getTraceId()
                        + "] failed on attempt " + job.attempts() + "/" + maxTries + ": " + ex.getMessage(),
                ex, false);

        // Let the consumer autonomously handle the exception (e.g. delete/ignore, fail fast, or release with custom delay)
        if (consumer != null) {
            try {
                queueManager.getConsumerRegistry().notifyException(consumer, job, context, ex);
            } catch (Exception hookEx) {
                emitJobLog(QueueLogEvent.Level.ERROR, QueueLogEvent.Category.HOOK_ERROR, job,
                        "Error in consumer onException hook for job " + job.getJobId() + ": " + hookEx.getMessage(),
                        hookEx, true);
            }
        }

        notifyException(job, ex);
        notifyInterceptors(QueueEvent.ofJob(QueueEvent.EventType.JOB_EXCEPTION, job, Duration.ZERO, elapsed, ex));

        if (job.hasFailed()) {
            // Consumer explicitly called context.fail(ex)
            recordFailedJob(job, consumer, context, job.failureCause() != null ? job.failureCause() : ex);
            return;
        }

        if (job.isDeleted()) {
            // Explicit deletion is terminal, even when requested by onException.
            releaseUniqueLockIfPresent(job);
            return;
        }

        if (job.isReleased()) {
            notifyFailureDecision(job, consumer, ex, false, Duration.ZERO);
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
            notifyFailureDecision(job, consumer, ex, false, retryDelay);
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

        if (job.maxTries() != null && job.maxTries() > 0) {
            return job.maxTries();
        }

        Integer limit = consumer == null ? null : consumer.maxTries();

        if (limit != null && limit > 0) {
            return limit;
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

        job.fail(ex);
        recordFailedJob(job, consumer, context, ex);

    }

    private void notifyFailureDecision(Job job, QueueConsumer<?> consumer, Throwable ex,
                                       boolean terminal, Duration delay) {

        QueueEvent.EventType type = terminal ? QueueEvent.EventType.JOB_FAILED : QueueEvent.EventType.JOB_RETRYING;
        JobFailure failure = new JobFailure(QueueEvent.ofJob(type, job, delay, Duration.ZERO, ex),
                resolveMaxTries(job, consumer), terminal, consumer == null);

        if (consumer != null) {

            try {
                consumer.onFail(failure);
            } catch (Throwable error) {
                emitJobLog(QueueLogEvent.Level.ERROR, QueueLogEvent.Category.HOOK_ERROR, job,
                        "Consumer failure callback failed", error, true);
            }

        }

        for (QueueInterceptor interceptor : snapshotInterceptors()) {

            try {
                interceptor.onFail(failure);
            } catch (Throwable error) {
                emitJobLog(QueueLogEvent.Level.ERROR, QueueLogEvent.Category.INTERCEPTOR_ERROR, job,
                        "Interceptor failure callback failed", error, true);
            }

        }

    }

    private void recordFailedJob(Job job, QueueConsumer<?> consumer, JobContext context, Throwable ex) {

        failedJobs.incrementAndGet();
        notifyFailureDecision(job, consumer, ex, true, Duration.ZERO);

        if (releaseUniqueLockOnFailure()) {
            releaseUniqueLockIfPresent(job);
        }

        try {

            FailedJobProvider custom = consumer == null ? null : consumer.failedJobProvider();
            FailedJobProvider store = custom != null ? custom : queueManager.resolveFailedJobProvider(job.getConnectionName());
            store.log(
                    job.getConnectionName(),
                    job.getQueue(),
                    job.getRawBody(),
                    ex
            );

        } catch (Throwable logEx) {
            emitJobLog(QueueLogEvent.Level.ERROR, QueueLogEvent.Category.FAILED_JOB_LOG_ERROR, job,
                    "Failed to record failed job " + job.getJobId() + ": " + logEx.getMessage(),
                    logEx, true);
        }

        if (consumer != null) {
            try {
                queueManager.getConsumerRegistry().notifyFailed(consumer, job, context, ex);
            } catch (Exception hookEx) {
                emitJobLog(QueueLogEvent.Level.ERROR, QueueLogEvent.Category.HOOK_ERROR, job,
                        "Error in consumer onFailed hook for job " + job.getJobId() + ": " + hookEx.getMessage(),
                        hookEx, true);
            }
        }

        notifyFailed(job, ex);
        notifyInterceptors(QueueEvent.ofJob(QueueEvent.EventType.JOB_FAILED, job, Duration.ZERO, Duration.ZERO, ex));
        JobChain.notifyCatchOnFailure(queueManager, job, ex);
        JobBatchDispatcher.recordFailure(queueManager, job);

    }

    protected void beforeProcess(Job job) {
        notifyListenersSafely(job, "beforeProcess", listener -> listener.beforeProcess(job));
    }

    protected void afterProcess(Job job) {
        notifyListenersSafely(job, "afterProcess", listener -> listener.afterProcess(job));
    }

    protected void notifyException(Job job, Throwable ex) {
        notifyListenersSafely(job, "onException", listener -> listener.onException(job, ex));
    }

    protected void notifyFailed(Job job, Throwable ex) {
        notifyListenersSafely(job, "onFailed", listener -> listener.onFailed(job, ex));
    }

    private void notifyListenersSafely(Job job, String hookName, Consumer<WorkerListener> action) {

        for (WorkerListener listener : snapshotListeners()) {
            try {
                action.accept(listener);
            } catch (Throwable ex) {
                emitJobLog(QueueLogEvent.Level.ERROR, QueueLogEvent.Category.LISTENER_ERROR, job,
                        "Error in WorkerListener." + hookName + " for job " + job.getJobId() + ": " + ex.getMessage(),
                        ex, true);
            }
        }

    }

    private void runWorkerInterceptorsSafely(String resolvedQueue, String hookName, Consumer<QueueInterceptor> action) {

        for (QueueInterceptor interceptor : snapshotInterceptors()) {
            try {
                action.accept(interceptor);
            } catch (Throwable ex) {
                emitLog(QueueLogEvent.ofWorker(
                        QueueLogEvent.Level.ERROR,
                        QueueLogEvent.Category.INTERCEPTOR_ERROR,
                        connectionName,
                        resolvedQueue,
                        "Error in QueueInterceptor." + hookName + ": " + ex.getMessage(),
                        ex
                ));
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
                emitLog(QueueLogEvent.ofEvent(
                        QueueLogEvent.Level.ERROR,
                        QueueLogEvent.Category.INTERCEPTOR_ERROR,
                        event,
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

            runWorkerInterceptorsSafely(resolvedQueue, "onWorkerStopping",
                    interceptor -> interceptor.onWorkerStopping(connectionName, resolvedQueue));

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

            runWorkerInterceptorsSafely(resolvedQueue, "onWorkerStopped",
                    interceptor -> interceptor.onWorkerStopped(connectionName, resolvedQueue));

        } finally {
            lifecycleLock.unlock();
        }

    }

    protected void emitJobLog(QueueLogEvent.Level level,
                              QueueLogEvent.Category category,
                              Job job,
                              String message,
                              Throwable error,
                              boolean includeStackTrace) {
        emitLog(QueueLogEvent.ofJob(level, category, job, message, error, includeStackTrace));
    }

    /**
     * Routes all internal worker log entries through {@link QueueManager#emitLog(QueueLogEvent)}.
     * Subclasses may override to customize logging behavior per worker.
     */
    protected void emitLog(QueueLogEvent event) {
        queueManager.emitLog(event);
    }

    @Override
    public void close() {
        stop();
    }
}
