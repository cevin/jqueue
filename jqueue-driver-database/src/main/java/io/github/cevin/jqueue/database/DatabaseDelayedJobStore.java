package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.delay.DelayedJobStore;

import javax.sql.DataSource;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * JDBC-backed {@link DelayedJobStore} storing due payloads in {@code jqueue_delayed_jobs}
 * using Unix epoch <strong>seconds</strong>.
 * <p>
 * Only manages local transaction commit/rollback when the borrowed connection has
 * {@code autoCommit == true}, keeping active container transactions intact.
 */
public class DatabaseDelayedJobStore implements DelayedJobStore {

    public static final String DEFAULT_DELAYED_JOBS_TABLE = "jqueue_delayed_jobs";

    private final JdbcConnectionProvider connectionProvider;
    private final String table;

    public DatabaseDelayedJobStore(DataSource dataSource) {
        this(JdbcConnectionProvider.fromDataSource(dataSource), DEFAULT_DELAYED_JOBS_TABLE);
    }

    public DatabaseDelayedJobStore(JdbcConnectionProvider connectionProvider) {
        this(connectionProvider, DEFAULT_DELAYED_JOBS_TABLE);
    }

    public DatabaseDelayedJobStore(JdbcConnectionProvider connectionProvider, String table) {

        this.connectionProvider = Objects.requireNonNull(connectionProvider, "connectionProvider must not be null");
        this.table = (table == null || table.isBlank()) ? DEFAULT_DELAYED_JOBS_TABLE : table;

    }

    public String getTable() {
        return table;
    }

    @Override
    public String store(String queue, String rawPayload, long availableAtEpochSeconds) {

        String sql = "INSERT INTO " + table + " (queue, payload, available_at) VALUES (?, ?, ?)";

        try {

            return connectionProvider.withConnection(conn -> {
                try (PreparedStatement ps = conn.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS)) {

                    ps.setString(1, queue);
                    ps.setString(2, rawPayload);
                    ps.setLong(3, availableAtEpochSeconds);
                    ps.executeUpdate();

                    try (ResultSet rs = ps.getGeneratedKeys()) {
                        if (rs.next()) {
                            return String.valueOf(rs.getLong(1));
                        }
                    }

                    return "";

                }
            });

        } catch (SQLException e) {
            throw new QueueException("Failed to store delayed job into database table " + table, e);
        }

    }

    protected boolean supportsSkipLocked(DatabaseMetaData metadata) throws SQLException {
        return JdbcClaimDialect.supportsSkipLocked(metadata);
    }

    @Override
    public List<String> claimDue(String queue, long nowEpochSeconds, int limit) {

        if (limit <= 0) {
            return List.of();
        }

        String selectSql = "SELECT id, payload FROM " + table
                + " WHERE queue = ? AND available_at <= ? ORDER BY available_at ASC, id ASC";
        String deleteSql = "DELETE FROM " + table + " WHERE id = ?";

        try {

            return connectionProvider.withConnection(conn -> {
                DatabaseMetaData metadata = conn.getMetaData();
                JdbcClaimDialect dialect = JdbcClaimDialect.resolve(metadata, supportsSkipLocked(metadata));
                boolean originalAutoCommit = conn.getAutoCommit();
                boolean manageTx = originalAutoCommit;

                if (manageTx) {
                    conn.setAutoCommit(false);
                }

                List<String> claimed = new ArrayList<>();

                try (PreparedStatement selectPs = conn.prepareStatement(dialect.query(selectSql));
                     PreparedStatement rowLock = dialect.rowLock(conn, table);
                     PreparedStatement deletePs = conn.prepareStatement(deleteSql)) {

                    dialect.limit(selectPs, 3, limit, limit);

                    selectPs.setString(1, queue);
                    selectPs.setLong(2, nowEpochSeconds);

                    try (ResultSet rs = selectPs.executeQuery()) {

                        while (claimed.size() < limit && rs.next()) {
                            long id = rs.getLong("id");

                            if (!dialect.canClaim(rowLock, id)) {
                                continue;
                            }

                            String payload = rs.getString("payload");
                            deletePs.setLong(1, id);

                            if (deletePs.executeUpdate() == 1) {
                                claimed.add(payload);
                            }
                        }

                    }

                    if (manageTx) {
                        conn.commit();
                    }

                    return claimed;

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
            throw new QueueException("Failed to claim due delayed jobs from database table " + table, e);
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
            throw new QueueException("Failed to count delayed jobs in database table " + table, e);
        }

    }
}
