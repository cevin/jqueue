package io.github.cevin.jqueue.spring;

import io.github.cevin.jqueue.core.worker.WorkerThreadType;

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

    /** Listener name. Used as the exact job name when jobs is empty. */
    String name() default "";

    /** Exact ordinary job names handled by this method on its configured connection and queue. */
    String[] jobs() default {};

    /**
     * Number of worker threads for this listener. 0 inherits queue/connection/global default.
     */
    int concurrency() default 0;

    /**
     * Sleep interval in milliseconds when the queue is empty.
     * Negative inherits queue/connection/global default; {@code 0} disables sleeping between polls.
     */
    long sleepMillis() default -1L;

    /**
     * Max retry attempts before moving to the failed job provider. 0 inherits queue/connection/global default.
     */
    int maxTries() default 0;

    /**
     * Backoff delay in seconds between retries. 0 inherits queue/connection/global default.
     */
    long backoffSeconds() default 0L;

    /**
     * Thread model for this listener. {@link WorkerThreadType#DEFAULT} inherits queue/connection/global default.
     */
    WorkerThreadType threadType() default WorkerThreadType.DEFAULT;

    /**
     * Whether to automatically start a background worker for this listener (skipped on {@code sync} driver).
     */
    boolean autoStart() default true;
}
