package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.failed.FailedJobRecord;
import io.github.cevin.jqueue.core.failed.JobFailure;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.worker.QueueWorker;
import io.github.cevin.jqueue.core.worker.WorkerOptions;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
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
    void malformedDeliveryReportsRawBodyOnceWithoutExecutingQueueFallback() throws Exception {

        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:malformed;DB_CLOSE_DELAY=-1");
        createH2Tables(ds);

        try (QueueManager manager = new QueueManager()) {

            manager.registerProvider(new DatabaseQueueServiceProvider(ds, true));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("db", "database").build());
            AtomicInteger calls = new AtomicInteger();
            AtomicReference<JobFailure> failure = new AtomicReference<>();
            manager.getConsumerRegistry().registerForQueue("db", "q", (data, ctx) -> calls.incrementAndGet());
            manager.addInterceptor(new QueueInterceptor() {
                @Override
                public void onFail(JobFailure event) {
                    failure.set(event);
                }
            });
            manager.connection("db").pushRaw("q", "{bad");
            var worker = manager.createWorker("db", "q", WorkerOptions.builder().maxTries(3).build());
            assertTrue(worker.runNextJob());
            assertFalse(worker.runNextJob());
            assertEquals(0, calls.get());
            assertTrue(failure.get().preparationFailed());
            assertTrue(failure.get().lastAttempt());
            assertEquals("{bad", failure.get().event().rawPayload());
            assertEquals("{bad", manager.getFailedJobProvider().all().get(0).payload());

        }

    }

    @Test
    void skipsLockedHeadWithoutCommittingCallerTransaction() throws Exception {

        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:locked_head;DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=500");
        createH2Tables(ds);
        JdbcDatabaseJobStore store = new JdbcDatabaseJobStore(JdbcConnectionProvider.fromDataSource(ds));
        store.insert("q", "one", 10, 10);
        store.insert("q", "two", 10, 10);

        try (Connection first = ds.getConnection()) {

            first.setAutoCommit(false);
            var borrowed = new JdbcDatabaseJobStore(JdbcConnectionProvider.fromConnection(first));
            assertEquals("one", borrowed.reserveNext("q", 20, 0).payload());
            assertFalse(first.getAutoCommit());
            assertEquals("two", store.reserveNext("q", 20, 0).payload());
            first.rollback();
            assertEquals("one", store.reserveNext("q", 21, 0).payload());

        }

    }

    @Test
    void conditionalUpdateRejectsStaleDeleteAndReleaseEvenWithinSameSecond() throws Exception {

        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:stale_claim;DB_CLOSE_DELAY=-1");
        createH2Tables(ds);
        var store = new JdbcDatabaseJobStore(JdbcConnectionProvider.fromDataSource(ds)) {
            @Override
            protected boolean supportsSkipLocked(DatabaseMetaData metadata) {
                return false;
            }
        };
        store.insert("q", "one", 10, 10);
        var first = store.reserveNext("q", 20, 0);
        var second = store.reserveNext("q", 20, 20);
        assertEquals(2, second.attempts());
        assertFalse(store.release(first, 20));
        assertFalse(store.delete(first));
        assertNull(store.reserveNext("q", 20, 0));
        assertTrue(store.delete(second));

    }

    @Test
    void constructsConfiguredStoresUsingBorrowedDataSource() throws Exception {

        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:adapter_class;DB_CLOSE_DELAY=-1");
        createH2Tables(ds);

        try (QueueManager manager = new QueueManager()) {

            manager.registerProvider(new DatabaseQueueServiceProvider(ds, false));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("db", "database")
                    .option("jobStoreClass", JdbcDatabaseJobStore.class.getName())
                    .option("failedJobProviderClass", DatabaseFailedJobProvider.class.getName()).build());
            assertEquals(0, manager.connection("db").size());
            var failures = manager.resolveFailedJobProvider("db");
            assertInstanceOf(DatabaseFailedJobProvider.class, failures);
            assertSame(failures, manager.resolveFailedJobProvider("db"));
            assertTrue(failures.all().isEmpty());

        }

    }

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
                backing.put(id, new StoredJob(id, rawPayload, 0, 0));
                return id;
            }

            @Override
            public StoredJob reserveNext(String queue, long nowEpochSeconds, long expiredReservedBeforeEpochSeconds) {
                var first = backing.values().stream().findFirst().orElse(null);
                if (first == null) {
                    return null;
                }
                StoredJob reserved = new StoredJob(first.id(), first.payload(), first.attempts() + 1, nowEpochSeconds);
                backing.put(first.id(), reserved);
                return reserved;
            }

            @Override
            public boolean delete(StoredJob job) {
                return backing.remove(job.id(), job);
            }

            @Override
            public boolean release(StoredJob job, long availableAtEpochSeconds) {
                return backing.replace(job.id(), job, new StoredJob(job.id(), job.payload(), job.attempts(), 0));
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
            s.execute("CREATE TABLE IF NOT EXISTS jqueue_locks (lock_key VARCHAR(255) PRIMARY KEY, owner_token VARCHAR(64) NOT NULL, expires_at BIGINT NOT NULL)");
        }

        DatabaseJobLockProvider lockProvider = new DatabaseJobLockProvider(ds);
        assertFalse(lockProvider.isConflict("order:1"));
        assertTrue(lockProvider.acquire("order:1", "first", Duration.ofSeconds(10)));
        assertTrue(lockProvider.isConflict("order:1"));
        assertFalse(lockProvider.acquire("order:1", "first", Duration.ofSeconds(10)));

        lockProvider.release("order:1", "first");
        assertFalse(lockProvider.isConflict("order:1"));
        assertTrue(lockProvider.acquire("order:1", "first", Duration.ofSeconds(1)));
        Thread.sleep(1150);
        assertFalse(lockProvider.isConflict("order:1"));
        assertTrue(lockProvider.acquire("order:1", "second", Duration.ofSeconds(5)));
        lockProvider.release("order:1", "first");
        assertTrue(lockProvider.isConflict("order:1"));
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
