package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.failed.FailedJobProvider;
import io.github.cevin.jqueue.core.failed.FailedJobRecord;
import io.github.cevin.jqueue.core.failed.InMemoryFailedJobProvider;
import io.github.cevin.jqueue.core.QueueException;

import javax.sql.DataSource;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * JDBC implementation of {@link FailedJobProvider}, mirroring Laravel's DatabaseFailedJobProvider.
 */
public class DatabaseFailedJobProvider implements FailedJobProvider {

    public static final String DEFAULT_FAILED_JOBS_TABLE = "jqueue_failed_jobs";

    private final JdbcConnectionProvider connectionProvider;
    private final String table;

    public DatabaseFailedJobProvider(DataSource dataSource) {
        this(JdbcConnectionProvider.fromDataSource(dataSource), DEFAULT_FAILED_JOBS_TABLE);
    }

    public DatabaseFailedJobProvider(JdbcConnectionProvider connectionProvider) {
        this(connectionProvider, DEFAULT_FAILED_JOBS_TABLE);
    }

    public DatabaseFailedJobProvider(DataSource dataSource, String table) {
        this(JdbcConnectionProvider.fromDataSource(dataSource), table);
    }

    public DatabaseFailedJobProvider(JdbcConnectionProvider connectionProvider, String table) {

        this.connectionProvider = Objects.requireNonNull(connectionProvider, "connectionProvider must not be null");
        this.table = (table == null || table.isBlank()) ? DEFAULT_FAILED_JOBS_TABLE : table;

    }

    @Override
    public String log(String connection, String queue, String payload, Throwable exception) {

        String id = UUID.randomUUID().toString();
        String sql = "INSERT INTO " + table
                + " (id, connection, queue, payload, exception, failed_at) VALUES (?, ?, ?, ?, ?, ?)";

        try {

            return connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql)) {

                    ps.setString(1, id);
                    ps.setString(2, connection);
                    ps.setString(3, queue);
                    ps.setString(4, payload == null ? "" : payload);
                    ps.setString(5, InMemoryFailedJobProvider.formatException(exception));
                    ps.setLong(6, Instant.now().getEpochSecond());
                    ps.executeUpdate();
                    return id;

                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to log failed job into database", e);
        }

    }

    @Override
    public List<FailedJobRecord> all() {

        String sql = "SELECT id, connection, queue, payload, exception, failed_at FROM " + table + " ORDER BY failed_at DESC";

        try {

            return connectionProvider.withConnection(conn -> {
                List<FailedJobRecord> result = new ArrayList<>();
                try (PreparedStatement ps = conn.prepareStatement(sql);
                     ResultSet rs = ps.executeQuery()) {

                    while (rs.next()) {
                        result.add(mapRow(rs));
                    }

                }
                return result;
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to list failed jobs", e);
        }

    }

    @Override
    public Optional<FailedJobRecord> find(String id) {

        String sql = "SELECT id, connection, queue, payload, exception, failed_at FROM " + table + " WHERE id = ?";

        try {

            return connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql)) {

                    ps.setString(1, id);

                    try (ResultSet rs = ps.executeQuery()) {
                        return rs.next() ? Optional.of(mapRow(rs)) : Optional.empty();
                    }

                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to find failed job: " + id, e);
        }

    }

    @Override
    public boolean forget(String id) {

        String sql = "DELETE FROM " + table + " WHERE id = ?";

        try {

            return connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql)) {

                    ps.setString(1, id);
                    return ps.executeUpdate() > 0;

                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to delete failed job: " + id, e);
        }

    }

    @Override
    public void flush() {

        String sql = "DELETE FROM " + table;

        try {

            connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    ps.executeUpdate();
                }
                return null;
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to flush failed jobs table", e);
        }

    }

    private FailedJobRecord mapRow(ResultSet rs) throws SQLException {

        return new FailedJobRecord(
                rs.getString("id"),
                rs.getString("connection"),
                rs.getString("queue"),
                rs.getString("payload"),
                rs.getString("exception"),
                Instant.ofEpochSecond(rs.getLong("failed_at"))
        );

    }
}
