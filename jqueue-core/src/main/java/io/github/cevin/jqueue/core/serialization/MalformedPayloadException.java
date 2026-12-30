package io.github.cevin.jqueue.core.serialization;

import io.github.cevin.jqueue.core.QueueException;

/** Permanent decoding failure. Transient client and serializer errors use the worker error path. */
public class MalformedPayloadException extends QueueException {

    public MalformedPayloadException(String message, Throwable cause) {
        super(message, cause);
    }
}
