package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.QueueException;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;

/**
 * Default/reference JDBC implementation of {@link DatabaseJobStore} using Unix epoch seconds.
 * See {@code README.md} for reference table schemas (MySQL 5.7/8.x, PostgreSQL, H2).
 * Users can replace this with their own MyBatis/JPA/jOOQ/custom-SQL {@link DatabaseJobStore}.
 */
public class JdbcDatabaseJobStore implements DatabaseJobStore {

    public static final String DEFAULT_JOBS_TABLE = "jqueue_jobs";

    private final JdbcConnectionProvider connectionProvider;
    private final String table;

    public JdbcDatabaseJobStore(JdbcConnectionProvider connectionProvider) {
        this(connectionProvider, DEFAULT_JOBS_TABLE);
    }

    public JdbcDatabaseJobStore(JdbcConnectionProvider connectionProvider, String table) {

        this.connectionProvider = Objects.requireNonNull(connectionProvider, "connectionProvider must not be null");
        this.table = (table == null || table.isBlank()) ? DEFAULT_JOBS_TABLE : table;

    }

    public JdbcConnectionProvider getConnectionProvider() {
        return connectionProvider;
    }

    public String getTable() {
        return table;
    }

    @Override
    public String insert(String queue, String rawPayload, long availableAtEpochSeconds, long createdAtEpochSeconds) {

        String sql = "INSERT INTO " + table
                + " (queue, payload, attempts, reserved_at, available_at, created_at) VALUES (?, ?, 0, NULL, ?, ?)";

        try {

            return connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS)) {

                    ps.setString(1, queue);
                    ps.setString(2, rawPayload);
                    ps.setLong(3, availableAtEpochSeconds);
                    ps.setLong(4, createdAtEpochSeconds);
                    ps.executeUpdate();

                    try (ResultSet rs = ps.getGeneratedKeys()) {

                        if (rs.next()) {
                            return String.valueOf(rs.getLong(1));
                        }

                    }
                    return null;

                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to insert job into database table " + table, e);
        }

    }

    @Override
    public StoredJob reserveNext(String queue, long nowEpochSeconds, long expiredReservedBeforeEpochSeconds) {

        String selectSql = "SELECT id, payload, attempts FROM " + table
                + " WHERE queue = ? AND ((reserved_at IS NULL AND available_at <= ?) OR (reserved_at IS NOT NULL AND reserved_at <= ?))"
                + " ORDER BY id ASC";
        String reserveSql = "UPDATE " + table
                + " SET reserved_at = ?, attempts = attempts + 1"
                + " WHERE id = ? AND ((reserved_at IS NULL AND available_at <= ?) OR (reserved_at IS NOT NULL AND reserved_at <= ?))";

        try {

            return connectionProvider.withConnection(conn -> {
                boolean originalAutoCommit = conn.getAutoCommit();
                boolean manageTx = originalAutoCommit;

                if (manageTx) {
                    conn.setAutoCommit(false);
                }

                try (PreparedStatement selectPs = conn.prepareStatement(selectSql);
                     PreparedStatement reservePs = conn.prepareStatement(reserveSql)) {

                    selectPs.setMaxRows(10);
                    selectPs.setString(1, queue);
                    selectPs.setLong(2, nowEpochSeconds);
                    selectPs.setLong(3, expiredReservedBeforeEpochSeconds);

                    try (ResultSet rs = selectPs.executeQuery()) {

                        while (rs.next()) {
                            long id = rs.getLong("id");
                            String rawPayload = rs.getString("payload");
                            int currentAttempts = rs.getInt("attempts");

                            reservePs.setLong(1, nowEpochSeconds);
                            reservePs.setLong(2, id);
                            reservePs.setLong(3, nowEpochSeconds);
                            reservePs.setLong(4, expiredReservedBeforeEpochSeconds);

                            if (reservePs.executeUpdate() == 1) {
                                if (manageTx) {
                                    conn.commit();
                                }
                                return new StoredJob(String.valueOf(id), rawPayload, currentAttempts + 1);
                            }
                        }

                    }

                    if (manageTx) {
                        conn.commit();
                    }

                    return null;

                } catch (Exception e) {
                    if (manageTx) {
                        conn.rollback();
                    }
                    throw e;
                } finally {
                    if (manageTx) {
                        conn.setAutoCommit(originalAutoCommit);
                    }
                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to reserve job from database table " + table, e);
        }

    }

    @Override
    public void delete(String id) {

        String sql = "DELETE FROM " + table + " WHERE id = ?";

        try {

            connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql)) {

                    ps.setLong(1, Long.parseLong(id));
                    ps.executeUpdate();

                }
                return null;
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to delete job record: " + id, e);
        }

    }

    @Override
    public void release(String id, long availableAtEpochSeconds) {

        String sql = "UPDATE " + table + " SET reserved_at = NULL, available_at = ? WHERE id = ?";

        try {

            connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql)) {

                    ps.setLong(1, availableAtEpochSeconds);
                    ps.setLong(2, Long.parseLong(id));
                    ps.executeUpdate();

                }
                return null;
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to release job record: " + id, e);
        }

    }

    @Override
    public long count(String queue) {

        String sql = "SELECT COUNT(*) FROM " + table + " WHERE queue = ?";

        try {

            return connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql)) {

                    ps.setString(1, queue);

                    try (ResultSet rs = ps.executeQuery()) {
                        return rs.next() ? rs.getLong(1) : 0L;
                    }

                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to count jobs in database table " + table, e);
        }

    }
}
