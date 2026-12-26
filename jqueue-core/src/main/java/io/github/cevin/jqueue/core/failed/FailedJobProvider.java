package io.github.cevin.jqueue.core.failed;

import io.github.cevin.jqueue.core.queue.Queue;

import java.util.List;
import java.util.Optional;

/**
 * Contract for storing and inspecting permanently failed jobs.
 * Mirrors Laravel's Illuminate\Queue\Failed\FailedJobProviderInterface.
 */
public interface FailedJobProvider {

    String log(String connection, String queue, String payload, Throwable exception);

    List<FailedJobRecord> all();

    Optional<FailedJobRecord> find(String id);

    boolean forget(String id);

    void flush();
}
