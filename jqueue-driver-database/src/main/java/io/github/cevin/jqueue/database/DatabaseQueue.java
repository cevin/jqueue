package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.lock.JobLockProvider;
import io.github.cevin.jqueue.core.lock.LockProviderFactory;
import io.github.cevin.jqueue.core.lock.LockStore;
import io.github.cevin.jqueue.core.job.JobReservationLostException;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JobSerializer;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Database queue driver mirroring Laravel's Illuminate\Queue\DatabaseQueue.
 * Delegates all SQL persistence to {@link DatabaseJobStore} (so users can plug in
 * custom SQL, table schemas, MyBatis, JPA, or jOOQ) and uses Unix epoch <strong>seconds</strong>.
 */
public class DatabaseQueue extends AbstractQueue implements LockProviderFactory {

    private final DatabaseJobStore jobStore;
    private final Duration retryAfter;

    public DatabaseQueue(String connectionName,
                         String defaultQueue,
                         Duration retryAfter,
                         JobSerializer serializer,
                         DatabaseJobStore jobStore) {

        super(connectionName, defaultQueue, serializer);
        this.jobStore = Objects.requireNonNull(jobStore, "jobStore must not be null");
        this.retryAfter = (retryAfter == null || retryAfter.isNegative()) ? Duration.ofSeconds(90) : retryAfter;

    }

    public DatabaseQueue(String connectionName,
                         String defaultQueue,
                         Duration retryAfter,
                         JobSerializer serializer,
                         JdbcConnectionProvider connectionProvider,
                         String table) {

        this(connectionName, defaultQueue, retryAfter, serializer,
                new JdbcDatabaseJobStore(connectionProvider, table));

    }

    public DatabaseQueue(String connectionName,
                         String defaultQueue,
                         Duration retryAfter,
                         JobSerializer serializer,
                         DataSource dataSource,
                         String table) {

        this(connectionName, defaultQueue, retryAfter, serializer,
                new JdbcDatabaseJobStore(JdbcConnectionProvider.fromDataSource(dataSource), table));

    }

    @Override
    public JobLockProvider createLockProvider(LockStore store) {

        if (!"database".equals(store.driver()) || !(jobStore instanceof JdbcDatabaseJobStore jdbc)) {
            throw new QueueException("Database locks need a JDBC store or an explicit JobLockProvider");
        }

        return new DatabaseJobLockProvider(jdbc.getConnectionProvider(), store.table());

    }

    public DatabaseJobStore getJobStore() {
        return jobStore;
    }

    public Duration getRetryAfter() {
        return retryAfter;
    }

    @Override
    protected String doPush(String queue, JobPayload payload) {

        String raw = serializePayload(payload);
        long nowSec = Instant.now().getEpochSecond();
        return jobStore.insert(queue, raw, nowSec, nowSec);

    }

    @Override
    public String pushRaw(String queue, String rawPayload) {

        long nowSec = Instant.now().getEpochSecond();
        return jobStore.insert(resolveQueue(queue), rawPayload, nowSec, nowSec);

    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {

        String raw = serializePayload(payload);
        long nowSec = Instant.now().getEpochSecond();
        long availableSec = nowSec + Math.max(0L, delay.toSeconds());
        return jobStore.insert(queue, raw, availableSec, nowSec);

    }

    @Override
    protected Job doPop(String queue) {

        long nowSec = Instant.now().getEpochSecond();
        long expiredReservationSec = nowSec - Math.max(0L, retryAfter.toSeconds());
        DatabaseJobStore.StoredJob stored = jobStore.reserveNext(queue, nowSec, expiredReservationSec);

        if (stored == null) {
            return null;
        }

        JobPayload payload = deserializePayload(stored.payload());
        return new DatabaseJob(this, stored, queue, getConnectionName(), payload);

    }

    protected void deleteRecord(DatabaseJobStore.StoredJob reservation) {

        if (!jobStore.delete(reservation)) {
            throw new JobReservationLostException(reservation.id());
        }

    }

    protected void releaseRecord(DatabaseJobStore.StoredJob reservation, Duration delay) {

        long nowSec = Instant.now().getEpochSecond();
        long delaySec = (delay == null || delay.isNegative()) ? 0L : delay.toSeconds();

        if (!jobStore.release(reservation, nowSec + delaySec)) {
            throw new JobReservationLostException(reservation.id());
        }

    }

    @Override
    public long size(String queue) {
        return jobStore.count(resolveQueue(queue));
    }
}
