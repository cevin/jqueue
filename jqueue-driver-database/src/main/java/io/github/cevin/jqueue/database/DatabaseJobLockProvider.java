package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.lock.JobLockProvider;
import io.github.cevin.jqueue.core.QueueException;

import javax.sql.DataSource;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Distributed {@link JobLockProvider} backed by a JDBC table ({@code jqueue_locks})
 * using Unix epoch <strong>seconds</strong>.
 */
public class DatabaseJobLockProvider implements JobLockProvider {

    public static final String DEFAULT_LOCKS_TABLE = "jqueue_locks";

    private final JdbcConnectionProvider connectionProvider;
    private final String table;

    public DatabaseJobLockProvider(DataSource dataSource) {
        this(JdbcConnectionProvider.fromDataSource(dataSource), DEFAULT_LOCKS_TABLE);
    }

    public DatabaseJobLockProvider(JdbcConnectionProvider connectionProvider) {
        this(connectionProvider, DEFAULT_LOCKS_TABLE);
    }

    public DatabaseJobLockProvider(JdbcConnectionProvider connectionProvider, String table) {

        this.connectionProvider = Objects.requireNonNull(connectionProvider, "connectionProvider must not be null");
        this.table = (table == null || table.isBlank()) ? DEFAULT_LOCKS_TABLE : table;

    }

    @Override
    public boolean isConflict(String key) {

        if (key == null || key.isBlank()) {
            return false;
        }

        long nowSec = Instant.now().getEpochSecond();
        String sql = "SELECT expires_at FROM " + table + " WHERE lock_key = ?";

        try {

            return connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql)) {

                    ps.setString(1, key);

                    try (ResultSet rs = ps.executeQuery()) {
                        return rs.next() && rs.getLong(1) > nowSec;
                    }

                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to check lock conflict for key: " + key, e);
        }

    }

    @Override
    public boolean acquire(String key, String token, Duration ttl) {

        if (key == null || key.isBlank()) {
            return true;
        }

        long nowSec = Instant.now().getEpochSecond();
        long ttlSec = (ttl == null || ttl.isNegative() || ttl.isZero())
                ? Duration.ofMinutes(5).toSeconds() : Math.max(1L, ttl.toSeconds());
        long expiresAtSec = nowSec + ttlSec;

        String deleteExpiredSql = "DELETE FROM " + table + " WHERE lock_key = ? AND expires_at <= ?";
        String insertSql = "INSERT INTO " + table + " (lock_key, owner_token, expires_at) VALUES (?, ?, ?)";

        try {

            return connectionProvider.withConnection(conn -> {
                try (PreparedStatement del = conn.prepareStatement(deleteExpiredSql)) {

                    del.setString(1, key);
                    del.setLong(2, nowSec);
                    del.executeUpdate();

                }

                try (PreparedStatement ins = conn.prepareStatement(insertSql)) {

                    ins.setString(1, key);
                    ins.setString(2, token);
                    ins.setLong(3, expiresAtSec);
                    ins.executeUpdate();
                    return true;

                } catch (SQLException ex) {
                    if (isDuplicateKeyException(ex)) {
                        return false;
                    }
                    throw ex;
                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to acquire lock for key: " + key, e);
        }

    }

    /**
     * Checks whether a {@link SQLException} represents a unique/primary key conflict.
     * Supports SQL standard state {@code 23xxx} (MySQL, PostgreSQL, H2, Oracle, SQL Server, DB2)
     * as well as SQLite's {@code SQLITE_CONSTRAINT} ({@code errorCode == 19}).
     */
    protected boolean isDuplicateKeyException(SQLException ex) {

        String state = ex.getSQLState();

        if (state != null && state.startsWith("23")) {
            return true;
        }

        String message = ex.getMessage();
        return ex.getErrorCode() == 19 && message != null && message.toLowerCase().contains("constraint");

    }

    @Override
    public void release(String key, String token) {

        if (key == null || key.isBlank()) {
            return;
        }

        String sql = "DELETE FROM " + table + " WHERE lock_key = ? AND owner_token = ?";

        try {

            connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql)) {

                    ps.setString(1, key);
                    ps.setString(2, token);
                    ps.executeUpdate();

                }
                return null;
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to release lock for key: " + key, e);
        }

    }
}
