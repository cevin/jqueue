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

    }

    protected void registerConsumerBeans() {

        Map<String, QueueConsumer> consumers = applicationContext.getBeansOfType(QueueConsumer.class);

        for (QueueConsumer<?> consumer : consumers.values()) {
            queueManager.getConsumerRegistry().register(consumer);
            WorkerOptions options = WorkerOptions.builder()
                    .concurrency(properties.getWorker().getConcurrency())
                    .sleep(Duration.ofMillis(properties.getWorker().getSleepMillis()))
                    .maxTries(consumer.maxTries() > 0 ? consumer.maxTries() : properties.getWorker().getMaxTries())
                    .backoff(!consumer.backoff().isZero()
                            ? consumer.backoff()
                            : Duration.ofSeconds(properties.getWorker().getBackoffSeconds()))
                    .exponentialBackoff(properties.getWorker().isExponentialBackoff())
                    .shutdownTimeout(Duration.ofSeconds(properties.getWorker().getShutdownTimeoutSeconds()))
                    .build();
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

        String handlerName = ann.handler().isBlank()
                ? targetClass.getName() + "#" + method.getName()
                : ann.handler();
        String connection = ann.connection().isBlank() ? null : ann.connection();
        Class<?> payloadType = resolvePayloadType(method);
        int maxTries = ann.maxTries() > 0 ? ann.maxTries() : properties.getWorker().getMaxTries();
        Duration backoff = ann.backoffSeconds() > 0
                ? Duration.ofSeconds(ann.backoffSeconds())
                : Duration.ofSeconds(properties.getWorker().getBackoffSeconds());

        MethodQueueConsumer consumer = new MethodQueueConsumer(
                bean, method, handlerName, ann.queue(), connection, payloadType, maxTries, backoff
        );
        queueManager.getConsumerRegistry().register(consumer);

        if (ann.autoStart()) {
            int concurrency = ann.concurrency() > 0 ? ann.concurrency() : properties.getWorker().getConcurrency();
            WorkerOptions options = WorkerOptions.builder()
                    .concurrency(concurrency)
                    .sleep(Duration.ofMillis(properties.getWorker().getSleepMillis()))
                    .maxTries(maxTries)
                    .backoff(backoff)
                    .exponentialBackoff(properties.getWorker().isExponentialBackoff())
                    .shutdownTimeout(Duration.ofSeconds(properties.getWorker().getShutdownTimeoutSeconds()))
                    .build();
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
