package io.github.cevin.jqueue.core.failed;

import io.github.cevin.jqueue.core.queue.Queue;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * No-op {@link FailedJobProvider} implementation.
 */
public class NoopFailedJobProvider implements FailedJobProvider {

    @Override
    public String log(String connection, String queue, String payload, Throwable exception) {
        return "";
    }

    @Override
    public List<FailedJobRecord> all() {
        return Collections.emptyList();
    }

    @Override
    public Optional<FailedJobRecord> find(String id) {
        return Optional.empty();
    }

    @Override
    public boolean forget(String id) {
        return false;
    }

    @Override
    public void flush() {
        // No-op
    }
}
