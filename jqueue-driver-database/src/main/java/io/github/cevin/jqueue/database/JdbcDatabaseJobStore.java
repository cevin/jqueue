package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.QueueException;

import java.sql.DatabaseMetaData;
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

    /** Older engines use a conditional update on a short list of candidates. */
    protected boolean supportsSkipLocked(DatabaseMetaData metadata) throws SQLException {

        int major = metadata.getDatabaseMajorVersion();
        int minor = metadata.getDatabaseMinorVersion();

        return switch (metadata.getDatabaseProductName()) {
            case "MySQL" -> major >= 8 && !metadata.getDatabaseProductVersion().contains("MariaDB");
            case "PostgreSQL" -> major > 9 || (major == 9 && minor >= 5);
            case "H2" -> major > 2 || (major == 2 && minor >= 2);
            default -> false;
        };

    }

    @Override
    public StoredJob reserveNext(String queue, long nowEpochSeconds, long expiredReservedBeforeEpochSeconds) {

        String selectSql = "SELECT id, payload, attempts FROM " + table
                + " WHERE queue = ? AND ((reserved_at IS NULL AND available_at <= ?) OR (reserved_at IS NOT NULL AND reserved_at <= ?))"
                + " ORDER BY id ASC";
        String reserveSql = "UPDATE " + table
                + " SET reserved_at = ?, attempts = attempts + 1"
                + " WHERE id = ? AND attempts = ? AND ((reserved_at IS NULL AND available_at <= ?) OR (reserved_at IS NOT NULL AND reserved_at <= ?))";

        try {

            return connectionProvider.withConnection(conn -> {
                boolean skipLocked = supportsSkipLocked(conn.getMetaData());
                String query = skipLocked ? selectSql + " LIMIT 1 FOR UPDATE SKIP LOCKED" : selectSql;
                boolean manageTx = conn.getAutoCommit();

                if (manageTx) {
                    conn.setAutoCommit(false);
                }

                try (PreparedStatement selectPs = conn.prepareStatement(query);
                     PreparedStatement reservePs = conn.prepareStatement(reserveSql)) {

                    if (!skipLocked) {
                        selectPs.setMaxRows(10);
                    }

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
                            reservePs.setInt(3, currentAttempts);
                            reservePs.setLong(4, nowEpochSeconds);
                            reservePs.setLong(5, expiredReservedBeforeEpochSeconds);

                            if (reservePs.executeUpdate() == 1) {
                                if (manageTx) {
                                    conn.commit();
                                }
                                return new StoredJob(String.valueOf(id), rawPayload, currentAttempts + 1, nowEpochSeconds);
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
                        conn.setAutoCommit(true);
                    }
                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to reserve job from database table " + table, e);
        }

    }

    @Override
    public boolean delete(StoredJob job) {
        return updateReservation("DELETE FROM " + table, job, null);
    }

    @Override
    public boolean release(StoredJob job, long availableAtEpochSeconds) {
        return updateReservation("UPDATE " + table + " SET reserved_at = NULL, available_at = ?", job, availableAtEpochSeconds);
    }

    private boolean updateReservation(String operation, StoredJob job, Long availableAt) {

        String sql = operation + " WHERE id = ? AND attempts = ? AND reserved_at = ?";

        try {

            return connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql)) {

                    int index = 1;

                    if (availableAt != null) {
                        ps.setLong(index++, availableAt);
                    }

                    ps.setLong(index++, Long.parseLong(job.id()));
                    ps.setInt(index++, job.attempts());
                    ps.setLong(index, job.reservedAt());
                    return ps.executeUpdate() == 1;

                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to update job reservation: " + job.id(), e);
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
