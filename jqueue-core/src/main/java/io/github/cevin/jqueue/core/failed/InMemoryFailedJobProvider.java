package io.github.cevin.jqueue.core.failed;

import io.github.cevin.jqueue.core.queue.Queue;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe in-memory {@link FailedJobProvider}, useful for local dev and testing.
 */
public class InMemoryFailedJobProvider implements FailedJobProvider {

    private final Map<String, FailedJobRecord> records = new ConcurrentHashMap<>();

    @Override
    public String log(String connection, String queue, String payload, Throwable exception) {

        String id = UUID.randomUUID().toString();
        records.put(id, new FailedJobRecord(
                id,
                connection,
                queue,
                payload,
                formatException(exception),
                Instant.now()
        ));
        return id;

    }

    @Override
    public List<FailedJobRecord> all() {
        return new ArrayList<>(records.values());
    }

    @Override
    public Optional<FailedJobRecord> find(String id) {
        return Optional.ofNullable(records.get(id));
    }

    @Override
    public boolean forget(String id) {
        return records.remove(id) != null;
    }

    @Override
    public void flush() {
        records.clear();
    }

    public static String formatException(Throwable exception) {

        if (exception == null) {
            return "";
        }

        StringWriter sw = new StringWriter();
        exception.printStackTrace(new PrintWriter(sw));
        return sw.toString();

    }
}
