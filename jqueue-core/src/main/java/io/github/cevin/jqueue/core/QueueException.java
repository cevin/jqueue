package io.github.cevin.jqueue.core;

/**
 * Base runtime exception for JQueue operations.
 */
public class QueueException extends RuntimeException {

    public QueueException(String message) {

        super(message);
    }

    public QueueException(String message, Throwable cause) {

        super(message, cause);
    }
}
