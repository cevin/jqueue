package io.github.cevin.jqueue.core.failed;

import io.github.cevin.jqueue.core.event.QueueEvent;

/** Retry decision, including failures before a consumer instance could be created. */
public record JobFailure(QueueEvent event, int maxTries, boolean lastAttempt, boolean preparationFailed) {

    public boolean willRetry() {
        return !lastAttempt;
    }

    public Throwable exception() {
        return event.exception();
    }
}
