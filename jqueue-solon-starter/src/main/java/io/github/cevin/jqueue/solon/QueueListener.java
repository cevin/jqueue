package io.github.cevin.jqueue.solon;

import io.github.cevin.jqueue.core.worker.WorkerThreadType;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares a Solon component method as a JQueue consumer.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface QueueListener {

    String queue() default "default";

    String connection() default "";

    String handler() default "";

    int concurrency() default 0;

    long sleepMillis() default -1L;

    int maxTries() default 0;

    long backoffSeconds() default 0L;

    WorkerThreadType threadType() default WorkerThreadType.DEFAULT;

    boolean autoStart() default true;
}
