package io.github.cevin.jqueue.spring.listener;

import io.github.cevin.jqueue.spring.autoconfigure.JQueueProperties;
import io.github.cevin.jqueue.spring.lifecycle.QueueWorkerLifecycle;
import io.github.cevin.jqueue.spring.QueueListener;

import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.worker.WorkerOptions;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.ApplicationContext;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.annotation.AnnotatedElementUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Map;

/**
 * Discovers both {@link QueueConsumer} beans and {@link QueueListener}-annotated methods,
 * registers them into {@link io.github.cevin.jqueue.core.consumer.ConsumerRegistry},
 * and schedules workers through {@link QueueWorkerLifecycle}.
 */
public class QueueConsumerRegistrar implements SmartInitializingSingleton {

    private final ApplicationContext applicationContext;
    private final QueueManager queueManager;
    private final QueueWorkerLifecycle workerLifecycle;
    private final JQueueProperties properties;

    public QueueConsumerRegistrar(ApplicationContext applicationContext,
                                    QueueManager queueManager,
                                    QueueWorkerLifecycle workerLifecycle,
                                    JQueueProperties properties) {

        this.applicationContext = applicationContext;
        this.queueManager = queueManager;
        this.workerLifecycle = workerLifecycle;
        this.properties = properties;

    }

    @Override
    public void afterSingletonsInstantiated() {

        registerConsumerBeans();
        registerAnnotatedListeners();
        registerConfiguredQueueWorkers();

    }

    /**
     * Auto-registers workers for queues explicitly declared under {@code jqueue.connections.<conn>.queues.<queue>.*},
     * enabling pure {@link io.github.cevin.jqueue.core.consumer.JQueueJob} apps without empty listener stubs.
     */
    protected void registerConfiguredQueueWorkers() {

        for (Map.Entry<String, JQueueProperties.ConnectionProperties> connEntry : properties.getConnections().entrySet()) {
            String connectionName = connEntry.getKey();
            Map<String, JQueueProperties.WorkerOverrides> queues = connEntry.getValue().getQueues();

            if (queues == null || queues.isEmpty()) {
                continue;
            }

            for (Map.Entry<String, JQueueProperties.WorkerOverrides> queueEntry : queues.entrySet()) {
                String queueName = queueEntry.getKey();
                JQueueProperties.WorkerOverrides overrides = queueEntry.getValue();

                if (overrides != null && Boolean.FALSE.equals(overrides.getAutoStart())) {
                    continue;
                }

                WorkerOptions options = properties.resolveWorkerOptions(
                        connectionName, queueName, null, null, null, null, null
                );
                workerLifecycle.registerWorker(connectionName, queueName, options);
            }
        }

    }

    protected void registerConsumerBeans() {

        Map<String, QueueConsumer> consumers = applicationContext.getBeansOfType(QueueConsumer.class);

        for (QueueConsumer<?> consumer : consumers.values()) {
            String target = consumer.connection() == null || consumer.connection().isBlank()
                    ? queueManager.getDefaultConnection() : consumer.connection();
            queueManager.getConsumerRegistry().registerListener(target, consumer.queue(), consumer);
            WorkerOptions options = properties.resolveWorkerOptions(
                    consumer.connection(),
                    consumer.queue(),
                    consumer.concurrency() > 0 ? consumer.concurrency() : null,
                    consumer.sleepMillis() >= 0L ? consumer.sleepMillis() : null,
                    null, null,
                    consumer.threadType().toVirtualThreadsOverride()
            );
            workerLifecycle.registerWorker(consumer.connection(), consumer.queue(), options);
        }

    }

    protected void registerAnnotatedListeners() {

        String[] beanNames = applicationContext.getBeanNamesForType(Object.class);

        for (String beanName : beanNames) {
            if (beanName.startsWith("org.springframework.")) {
                continue;
            }

            Object bean = applicationContext.getBean(beanName);
            Class<?> targetClass = AopUtils.getTargetClass(bean);
            Map<Method, QueueListener> methods = MethodIntrospector.selectMethods(
                    targetClass,
                    (MethodIntrospector.MetadataLookup<QueueListener>) method ->
                            AnnotatedElementUtils.findMergedAnnotation(method, QueueListener.class)
            );

            for (Map.Entry<Method, QueueListener> entry : methods.entrySet()) {
                Method method = entry.getKey();
                QueueListener ann = entry.getValue();
                registerMethodListener(bean, targetClass, method, ann);
            }
        }

    }

    protected void registerMethodListener(Object bean, Class<?> targetClass, Method method, QueueListener ann) {

        String declaredName = ann.name().isBlank() ? ann.handler() : ann.name();
        String handlerName = declaredName.isBlank() ? targetClass.getName() + "#" + method.getName() : declaredName;
        String connection = ann.connection().isBlank() ? null : ann.connection();
        Class<?> payloadType = resolvePayloadType(method);
        WorkerOptions options = properties.resolveWorkerOptions(
                connection,
                ann.queue(),
                ann.concurrency() > 0 ? ann.concurrency() : null,
                ann.sleepMillis() >= 0L ? ann.sleepMillis() : null,
                null, null,
                ann.threadType().toVirtualThreadsOverride()
        );

        MethodQueueConsumer consumer = new MethodQueueConsumer(
                bean, method, handlerName, ann.queue(), connection, payloadType,
                ann.maxTries() > 0 ? ann.maxTries() : null,
                ann.backoffSeconds() > 0 ? Duration.ofSeconds(ann.backoffSeconds()) : Duration.ZERO
        );
        String routeConnection = connection == null ? queueManager.getDefaultConnection() : connection;
        queueManager.getConsumerRegistry().registerListener(routeConnection, ann.queue(), consumer, ann.jobs());

        if (ann.autoStart()) {
            workerLifecycle.registerWorker(connection, ann.queue(), options);
        }

    }

    private Class<?> resolvePayloadType(Method method) {

        Class<?>[] params = method.getParameterTypes();

        if (params.length == 0) {
            return Void.class;
        }

        if (params.length == 1) {
            return JobContext.class.isAssignableFrom(params[0]) ? Void.class : params[0];
        }

        return JobContext.class.isAssignableFrom(params[0]) ? params[1] : params[0];

    }
}
