package io.github.cevin.jqueue.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares a Spring bean method as a JQueue consumer.
 * Supported method signatures:
 * <ul>
 *     <li>{@code void handle(MyPayload payload)}</li>
 *     <li>{@code void handle(MyPayload payload, JobContext context)}</li>
 *     <li>{@code void handle(JobContext context)}</li>
 *     <li>{@code void handle()}</li>
 * </ul>
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface QueueListener {

    /**
     * Queue name to consume from.
     */
    String queue() default "default";

    /**
     * Connection name defined under {@code jqueue.connections.*}. Empty uses {@code jqueue.default-connection}.
     */
    String connection() default "";

    /**
     * Logical handler name used for routing. Defaults to {@code ClassName#methodName}.
     */
    String handler() default "";

    /**
     * Number of worker threads for this listener. 0 uses {@code jqueue.worker.concurrency}.
     */
    int concurrency() default 0;

    /**
     * Max retry attempts before moving to the failed job provider. 0 uses {@code jqueue.worker.max-tries}.
     */
    int maxTries() default 0;

    /**
     * Backoff delay in seconds between retries. 0 uses {@code jqueue.worker.backoff-seconds}.
     */
    long backoffSeconds() default 0L;

    /**
     * Whether to automatically start a background worker for this listener (skipped on {@code sync} driver).
     */
    boolean autoStart() default true;
}
