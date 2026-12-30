package io.github.cevin.jqueue.core.consumer;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JobSerializer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Registry mapping logical handler names (and optionally queue names) to {@link QueueConsumer} instances,
 * with Laravel-style global & per-consumer {@link JobMiddleware} pipeline and lifecycle hooks.
 */
public class ConsumerRegistry {

    private final Map<String, QueueConsumer<?>> handlers = new ConcurrentHashMap<>();
    // Bind defaults to registration names so aliases can be removed independently.
    private final Map<String, String> queueDefaults = new ConcurrentHashMap<>();
    private final List<JobMiddleware> globalMiddleware = new CopyOnWriteArrayList<>();
    private JobSerializer serializer;
    private java.util.function.Consumer<JQueueJob> jobInitializer;

    public ConsumerRegistry(JobSerializer serializer) {
        this.serializer = Objects.requireNonNull(serializer, "serializer must not be null");
    }

    public void setJobInitializer(java.util.function.Consumer<JQueueJob> jobInitializer) {
        this.jobInitializer = jobInitializer;
    }

    public void setSerializer(JobSerializer serializer) {
        this.serializer = Objects.requireNonNull(serializer, "serializer must not be null");
    }

    public JobSerializer getSerializer() {
        return serializer;
    }

    public ConsumerRegistry addMiddleware(JobMiddleware middleware) {

        Objects.requireNonNull(middleware, "middleware must not be null");
        globalMiddleware.add(middleware);
        return this;

    }

    public List<JobMiddleware> getGlobalMiddleware() {
        return Collections.unmodifiableList(globalMiddleware);
    }

    public <T> ConsumerRegistry register(QueueConsumer<T> consumer) {

        Objects.requireNonNull(consumer, "consumer must not be null");
        return register(consumer.handlerName(), consumer);

    }

    public <T> ConsumerRegistry register(String handlerName, QueueConsumer<T> consumer) {

        Objects.requireNonNull(handlerName, "handlerName must not be null");
        Objects.requireNonNull(consumer, "consumer must not be null");
        return bind(handlerName, consumer, consumer.queue(), false);

    }

    public <T> ConsumerRegistry registerForQueue(String queue, QueueConsumer<T> consumer) {

        Objects.requireNonNull(queue, "queue must not be null");
        Objects.requireNonNull(consumer, "consumer must not be null");
        return bind(consumer.handlerName(), consumer, queue, true);

    }

    private synchronized ConsumerRegistry bind(String handlerName, QueueConsumer<?> consumer,
                                               String queue, boolean explicitDefault) {

        QueueConsumer<?> previous = handlers.put(handlerName, consumer);

        if (previous != null && previous != consumer) {
            queueDefaults.values().removeIf(handlerName::equals);
        }

        if (explicitDefault) {
            queueDefaults.put(queue, handlerName);
        } else if (queue != null && !queue.isBlank()) {
            queueDefaults.putIfAbsent(queue, handlerName);
        }

        return this;

    }

    public Optional<QueueConsumer<?>> find(String handlerName) {

        if (handlerName == null) {
            return Optional.empty();
        }

        return Optional.ofNullable(handlers.get(handlerName));

    }

    public Optional<QueueConsumer<?>> resolve(JobPayload payload) {

        if (payload == null) {
            return Optional.empty();
        }

        String handler = payload.getHandler();
        QueueConsumer<?> consumer = handlers.get(handler);

        if (consumer == null && payload.getQueue() != null) {
            String defaultHandler = queueDefaults.get(payload.getQueue());
            consumer = defaultHandler == null ? null : handlers.get(defaultHandler);
        }

        if (consumer == null && handler != null && handler.startsWith(JQueueJob.HANDLER_PREFIX)) {
            consumer = resolveSelfContainedJobConsumer(payload);
        }

        return Optional.ofNullable(consumer);

    }

    @SuppressWarnings("unchecked")
    protected QueueConsumer<?> resolveSelfContainedJobConsumer(JobPayload payload) {

        String className = payload.getHandler().substring(JQueueJob.HANDLER_PREFIX.length());

        try {

            ClassLoader classLoader = Thread.currentThread().getContextClassLoader();

            if (classLoader == null) {
                classLoader = ConsumerRegistry.class.getClassLoader();
            }

            Class<?> clazz = Class.forName(className, false, classLoader);

            if (!JQueueJob.class.isAssignableFrom(clazz)) {
                return null;
            }

            Class<? extends JQueueJob> jobClass = (Class<? extends JQueueJob>) clazz;
            JQueueJob instance = serializer.deserializeData(payload.getData(), jobClass);

            if (instance != null && jobInitializer != null) {
                jobInitializer.accept(instance);
            }

            return new SelfContainedJobConsumer(instance, jobClass);

        } catch (ClassNotFoundException e) {
            return null;
        }

    }

    private static final class SelfContainedJobConsumer implements QueueConsumer<JQueueJob> {
        private final JQueueJob prototype;
        private final Class<JQueueJob> jobClass;

        @SuppressWarnings("unchecked")
        private SelfContainedJobConsumer(JQueueJob prototype, Class<? extends JQueueJob> jobClass) {

            this.prototype = prototype;
            this.jobClass = (Class<JQueueJob>) jobClass;

        }

        @Override
        public String handlerName() {
            return JQueueJob.HANDLER_PREFIX + jobClass.getName();
        }

        @Override
        public String queue() {
            return prototype.queue();
        }

        @Override
        public String connection() {
            return prototype.connection();
        }

        @Override
        public Class<JQueueJob> payloadType() {

            return jobClass;
        }

        @Override
        public int maxTries() {
            return prototype.maxTries();
        }

        @Override
        public java.time.Duration backoff() {
            return prototype.backoff();
        }

        @Override
        public List<java.time.Duration> backoffSchedule() {
            return prototype.backoffSchedule();
        }

        @Override
        public java.time.Instant retryUntil(JobContext context) {
            return prototype.retryUntil(context);
        }

        @Override
        public boolean shouldRetry(Throwable exception, int attempt) {
            return prototype.shouldRetry(exception, attempt);
        }

        @Override
        public long timeoutSeconds() {
            return prototype.timeoutSeconds();
        }

        @Override
        public List<JobMiddleware> middleware() {
            return prototype.middleware();
        }

        @Override
        public void onBefore(JQueueJob payload, JobContext context) throws Exception {
            payload.onBefore(context);
        }

        @Override
        public void handle(JQueueJob payload, JobContext context) throws Exception {
            payload.handle(context);
        }

        @Override
        public void onSuccess(JQueueJob payload, JobContext context) {
            payload.onSuccess(context);
        }

        @Override
        public void onException(JQueueJob payload, JobContext context, Throwable exception) {
            payload.onException(context, exception);
        }

        @Override
        public void onFailed(JQueueJob payload, JobContext context, Throwable exception) {
            payload.onFailed(context, exception);
        }
    }

    public Map<String, QueueConsumer<?>> all() {
        return Collections.unmodifiableMap(handlers);
    }

    public synchronized boolean unregister(String handlerName) {

        if (handlers.remove(handlerName) == null) {
            return false;
        }

        queueDefaults.values().removeIf(handlerName::equals);
        return true;

    }

    public synchronized void clear() {

        handlers.clear();
        queueDefaults.clear();

    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    public void invoke(QueueConsumer consumer, Job job, JobContext context) throws Exception {

        Object data = deserializeData(job.getPayload(), consumer);
        List<JobMiddleware> chain = new ArrayList<>(globalMiddleware);
        List<JobMiddleware> consumerMw = consumer.middleware();

        if (consumerMw != null && !consumerMw.isEmpty()) {
            chain.addAll(consumerMw);
        }

        JobMiddleware.Next terminal = () -> {
            consumer.onBefore(data, context);

            if (job.isDeleted() || job.isReleased() || job.hasFailed()) {
                return;
            }

            consumer.handle(data, context);
        };

        executeChain(chain, 0, data, context, terminal);

    }

    private void executeChain(List<JobMiddleware> chain,
                              int index,
                              Object data,
                              JobContext context,
                              JobMiddleware.Next terminal) throws Exception {

        if (index >= chain.size()) {
            terminal.proceed();
            return;
        }

        JobMiddleware current = chain.get(index);
        current.handle(data, context, () -> executeChain(chain, index + 1, data, context, terminal));

    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    public void notifySuccess(QueueConsumer consumer, Job job, JobContext context) {

        Object data = safeDeserialize(job, consumer);
        consumer.onSuccess(data, context);

    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    public void notifyException(QueueConsumer consumer, Job job, JobContext context, Throwable exception) {

        Object data = safeDeserialize(job, consumer);
        consumer.onException(data, context, exception);

    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    public void notifyFailed(QueueConsumer consumer, Job job, JobContext context, Throwable exception) {

        Object data = safeDeserialize(job, consumer);
        consumer.onFailed(data, context, exception);

    }

    private Object safeDeserialize(Job job, QueueConsumer<?> consumer) {

        try {
            return deserializeData(job.getPayload(), consumer);
        } catch (Exception ignored) {
            return null;
        }

    }

    protected Object deserializeData(JobPayload payload, QueueConsumer<?> consumer) {

        if (consumer instanceof SelfContainedJobConsumer self) {
            return self.prototype;
        }

        Class<?> targetType = consumer.payloadType();

        if (targetType == null || targetType == Void.class) {
            return null;
        }

        if (targetType == JobPayload.class) {
            return payload;
        }

        return serializer.deserializeData(payload.getData(), targetType);

    }
}
