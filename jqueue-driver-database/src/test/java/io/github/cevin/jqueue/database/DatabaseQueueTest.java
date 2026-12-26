package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.failed.FailedJobRecord;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.worker.QueueWorker;
import io.github.cevin.jqueue.core.worker.WorkerOptions;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class DatabaseQueueTest {

    @Test
    void databaseDriverEndToEndWithH2AndSecondPrecision() throws Exception {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:jqueue_test;DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");

        // Apply the H2 test schema before starting the queue worker
        createH2Tables(ds);

        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new DatabaseQueueServiceProvider(ds, true));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("db", "database")
                    .defaultQueue("orders")
                    .retryAfter(Duration.ofSeconds(30))
                    .build());
            manager.setDefaultConnection("db");

            AtomicReference<String> consumed = new AtomicReference<>();
            AtomicInteger attempts = new AtomicInteger();

            manager.getConsumerRegistry().register("order-created", (payload, ctx) -> {
                if ("fail".equals(payload)) {
                    throw new RuntimeException("db boom");
                }
                if (attempts.incrementAndGet() == 1) {
                    throw new RuntimeException("transient");
                }
                consumed.set(String.valueOf(payload));
            });

            manager.dispatcher()
                    .dispatch("order-created", "order-1001")
                    .onQueue("orders")
                    .delay(Duration.ofSeconds(2))
                    .maxTries(2)
                    .send();

            assertEquals(1L, manager.connection("db").size("orders"));

            QueueWorker worker = manager.createWorker("db", "orders", WorkerOptions.defaults());
            assertFalse(worker.runNextJob());

            Thread.sleep(2150);
            assertTrue(worker.runNextJob());
            assertEquals(1, attempts.get());
            assertEquals(1L, manager.connection("db").size("orders"));

            assertTrue(worker.runNextJob());
            assertEquals("order-1001", consumed.get());
            assertEquals(0L, manager.connection("db").size("orders"));

            manager.dispatcher()
                    .dispatch("order-created", "fail")
                    .onQueue("orders")
                    .maxTries(1)
                    .send();
            assertTrue(worker.runNextJob());
            List<FailedJobRecord> failed = manager.getFailedJobProvider().all();
            assertEquals(1, failed.size());
            assertEquals("db", failed.get(0).connection());
            assertEquals("orders", failed.get(0).queue());
        }
    }

    @Test
    void databaseDriverSupportsRawJdbcConnectionWithoutClosingIt() throws Exception {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:jqueue_raw_conn;DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");

        createH2Tables(ds);

        try (Connection rawConn = ds.getConnection();
             QueueManager manager = new QueueManager()) {
            manager.registerProvider(new DatabaseQueueServiceProvider(rawConn, false));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("raw-db", "database")
                    .defaultQueue("events")
                    .build());

            AtomicReference<String> received = new AtomicReference<>();
            manager.getConsumerRegistry().register("evt", (payload, ctx) -> received.set(String.valueOf(payload)));
            manager.dispatcher().dispatch("evt", "hello-conn").onConnection("raw-db").onQueue("events").send();

            QueueWorker worker = manager.createWorker("raw-db", "events", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());
            assertEquals("hello-conn", received.get());
            assertFalse(rawConn.isClosed(), "Externally managed JDBC Connection must remain open");
        }
    }

    @Test
    void supportsCustomDatabaseJobStoreImplementation() {
        Map<String, DatabaseJobStore.StoredJob> backing = new ConcurrentHashMap<>();
        AtomicInteger seq = new AtomicInteger();

        DatabaseJobStore customStore = new DatabaseJobStore() {
            @Override
            public String insert(String queue, String rawPayload, long availableAtEpochSeconds, long createdAtEpochSeconds) {
                String id = "custom-" + seq.incrementAndGet();
                backing.put(id, new StoredJob(id, rawPayload, 0));
                return id;
            }

            @Override
            public StoredJob reserveNext(String queue, long nowEpochSeconds, long expiredReservedBeforeEpochSeconds) {
                var first = backing.values().stream().findFirst().orElse(null);
                if (first == null) {
                    return null;
                }
                StoredJob reserved = new StoredJob(first.id(), first.payload(), first.attempts() + 1);
                backing.put(first.id(), reserved);
                return reserved;
            }

            @Override
            public void delete(String id) {
                backing.remove(id);
            }

            @Override
            public void release(String id, long availableAtEpochSeconds) {
            }

            @Override
            public long count(String queue) {
                return backing.size();
            }
        };

        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new DatabaseQueueServiceProvider(customStore));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("custom-db", "database").build());

            AtomicReference<String> received = new AtomicReference<>();
            manager.getConsumerRegistry().register("c", (p, ctx) -> received.set(String.valueOf(p)));
            manager.dispatcher().dispatch("c", "via-store").onConnection("custom-db").send();

            assertEquals(1L, manager.connection("custom-db").size());
            QueueWorker worker = manager.createWorker("custom-db", "default", WorkerOptions.defaults());
            assertTrue(worker.runNextJob());
            assertEquals("via-store", received.get());
            assertEquals(0L, manager.connection("custom-db").size());
        }
    }

    @Test
    void databaseJobLockProviderHandlesConflictExpiryAndReleaseInSeconds() throws Exception {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:jqueue_locks_test;DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");

        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE IF NOT EXISTS jqueue_locks (lock_key VARCHAR(255) PRIMARY KEY, expires_at BIGINT NOT NULL)");
        }

        DatabaseJobLockProvider lockProvider = new DatabaseJobLockProvider(ds);
        assertFalse(lockProvider.isConflict("order:1"));
        assertTrue(lockProvider.acquire("order:1", Duration.ofSeconds(10)));
        assertTrue(lockProvider.isConflict("order:1"));
        assertFalse(lockProvider.acquire("order:1", Duration.ofSeconds(10)));

        lockProvider.release("order:1");
        assertFalse(lockProvider.isConflict("order:1"));
        assertTrue(lockProvider.acquire("order:1", Duration.ofSeconds(1)));
        Thread.sleep(1150);
        assertFalse(lockProvider.isConflict("order:1"));
        assertTrue(lockProvider.acquire("order:1", Duration.ofSeconds(5)));
    }

    private static void createH2Tables(JdbcDataSource ds) throws Exception {
        try (Connection c = ds.getConnection(); Statement s = c.createStatement()) {
            s.execute("""
                    CREATE TABLE IF NOT EXISTS jqueue_jobs (
                        id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                        queue VARCHAR(255) NOT NULL,
                        payload TEXT NOT NULL,
                        attempts INT NOT NULL DEFAULT 0,
                        reserved_at BIGINT NULL,
                        available_at BIGINT NOT NULL,
                        created_at BIGINT NOT NULL
                    )
                    """);
            s.execute("""
                    CREATE TABLE IF NOT EXISTS jqueue_failed_jobs (
                        id VARCHAR(64) PRIMARY KEY,
                        connection VARCHAR(255) NOT NULL,
                        queue VARCHAR(255) NOT NULL,
                        payload TEXT NOT NULL,
                        exception TEXT NOT NULL,
                        failed_at BIGINT NOT NULL
                    )
                    """);
        }
    }
}
