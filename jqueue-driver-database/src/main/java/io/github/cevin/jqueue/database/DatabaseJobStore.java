package io.github.cevin.jqueue.database;

/**
 * Persistence contract decoupling {@link DatabaseQueue} from specific SQL dialects,
 * table schemas, or ORM frameworks (JDBC, MyBatis, JPA, jOOQ, sharded tables).
 * All timestamps use Unix epoch <strong>seconds</strong>.
 */
public interface DatabaseJobStore {

    record StoredJob(String id, String payload, int attempts) {
    }

    /**
     * Inserts a new job row and returns its generated identifier.
     */
    String insert(String queue, String rawPayload, long availableAtEpochSeconds, long createdAtEpochSeconds);

    /**
     * Atomically selects and reserves the next available (or expired-reservation) job,
     * incrementing {@code attempts} by 1. Returns {@code null} if no job is available.
     */
    StoredJob reserveNext(String queue, long nowEpochSeconds, long expiredReservedBeforeEpochSeconds);

    /**
     * Permanently deletes a completed or failed job row.
     */
    void delete(String id);

    /**
     * Releases a reserved job back to the queue to become available at {@code availableAtEpochSeconds}.
     */
    void release(String id, long availableAtEpochSeconds);

    /**
     * Returns the total number of rows currently stored for the given queue.
     */
    long count(String queue);
}
