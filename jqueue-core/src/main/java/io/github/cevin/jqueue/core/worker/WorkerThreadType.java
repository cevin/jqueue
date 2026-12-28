package io.github.cevin.jqueue.core.worker;

/**
 * Selects the thread model used by a {@link QueueWorker}.
 * When {@link #VIRTUAL} is requested on a JVM that does not support virtual threads,
 * JQueue automatically falls back to platform threads.
 */
public enum WorkerThreadType {

    /**
     * Inherit from the queue, connection, or global default configuration.
     */
    DEFAULT,

    /**
     * Always run worker loops on daemon platform threads.
     */
    PLATFORM,

    /**
     * Run worker loops on virtual threads when supported by the JVM (JDK 21+),
     * automatically falling back to daemon platform threads otherwise.
     */
    VIRTUAL;

    public Boolean toVirtualThreadsOverride() {

        return switch (this) {
            case VIRTUAL -> Boolean.TRUE;
            case PLATFORM -> Boolean.FALSE;
            case DEFAULT -> null;
        };

    }
}
