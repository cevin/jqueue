package io.github.cevin.jqueue.spring.listener;

import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;

/**
 * Adapts a {@link QueueListener}-annotated method into a {@link QueueConsumer}.
 */
public class MethodQueueConsumer implements QueueConsumer<Object> {

    private final Object bean;
    private final Method method;
    private final String handlerName;
    private final String queue;
    private final String connection;
    private final Class<?> payloadType;
    private final Integer maxTries;
    private final Duration backoff;

    public MethodQueueConsumer(Object bean,
                               Method method,
                               String handlerName,
                               String queue,
                               String connection,
                               Class<?> payloadType,
                               Integer maxTries,
                               Duration backoff) {

        this.bean = bean;
        this.method = method;
        this.method.setAccessible(true);
        this.handlerName = handlerName;
        this.queue = queue;
        this.connection = connection;
        this.payloadType = payloadType;
        this.maxTries = maxTries;
        this.backoff = backoff == null ? Duration.ZERO : backoff;

    }

    @Override
    public String handlerName() {
        return handlerName;
    }

    @Override
    public String queue() {
        return queue;
    }

    @Override
    public String connection() {
        return connection;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Class<Object> payloadType() {

        return (Class<Object>) payloadType;
    }

    @Override
    public Integer maxTries() {
        return maxTries;
    }

    @Override
    public Duration backoff() {
        return backoff;
    }

    @Override
    public void handle(Object payload, JobContext context) throws Exception {

        Class<?>[] params = method.getParameterTypes();

        try {

            if (params.length == 0) {
                method.invoke(bean);
            } else if (params.length == 1) {
                if (JobContext.class.isAssignableFrom(params[0])) {
                    method.invoke(bean, context);
                } else {
                    method.invoke(bean, payload);
                }
            } else if (params.length == 2) {
                if (JobContext.class.isAssignableFrom(params[0])) {
                    method.invoke(bean, context, payload);
                } else {
                    method.invoke(bean, payload, context);
                }
            } else {
                throw new IllegalStateException("@QueueListener method " + method
                        + " supports at most 2 parameters (payload, JobContext)");
            }

        } catch (InvocationTargetException e) {
            Throwable target = e.getTargetException();

            if (target instanceof Exception ex) {
                throw ex;
            }

            if (target instanceof Error err) {
                throw err;
            }

            throw new RuntimeException(target);
        }

    }
}
