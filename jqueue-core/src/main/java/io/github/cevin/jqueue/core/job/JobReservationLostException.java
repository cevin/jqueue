package io.github.cevin.jqueue.core.job;

import io.github.cevin.jqueue.core.QueueException;

/** A later delivery now owns the job. The stale worker must stop processing it. */
public class JobReservationLostException extends QueueException {

    public JobReservationLostException(String id) {
        super("Job reservation is no longer current: " + id);
    }
}
