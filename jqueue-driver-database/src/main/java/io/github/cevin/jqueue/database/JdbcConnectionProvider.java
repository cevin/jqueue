package io.github.cevin.jqueue.database;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Objects;

/**
 * Unified JDBC connection adapter so {@link DatabaseQueue} and {@link DatabaseFailedJobProvider}
 * work seamlessly with:
 * <ul>
 *     <li>a {@link DataSource} (HikariCP, Druid, Spring Boot DataSource, etc.)</li>
 *     <li>a single externally managed {@link Connection} (will not be closed after use)</li>
 *     <li>a custom {@code getConnection() / releaseConnection()} strategy (e.g., Spring {@code DataSourceUtils})</li>
 *     <li>raw JDBC URL / username / password credentials</li>
 * </ul>
 */
@FunctionalInterface
public interface JdbcConnectionProvider {

    Connection getConnection() throws SQLException;

    /**
     * Releases a connection obtained from {@link #getConnection()}.
     * Defaults to closing the connection unless overridden (e.g., single shared connection or Spring tx-aware).
     */
    default void releaseConnection(Connection connection) {

        if (connection == null) {
            return;
        }

        try {
            connection.close();
        } catch (SQLException ignored) {
            // Best effort close
        }
    }

    /**
     * Convenience helper that acquires a connection, executes work, and always releases it safely.
     */
    default <R> R withConnection(SqlFunction<Connection, R> callback) throws SQLException {

        Connection conn = getConnection();

        try {
            return callback.apply(conn);
        } finally {
            releaseConnection(conn);
        }
    }

    static JdbcConnectionProvider fromDataSource(DataSource dataSource) {
        Objects.requireNonNull(dataSource, "dataSource must not be null");
        return dataSource::getConnection;
    }

    /**
     * Wraps an existing JDBC {@link Connection} without closing it after each queue operation.
     */
    static JdbcConnectionProvider fromConnection(Connection connection) {
        Objects.requireNonNull(connection, "connection must not be null");
        return new JdbcConnectionProvider() {
            @Override
            public Connection getConnection() {

                return connection;
            }

            @Override
            public void releaseConnection(Connection conn) {

                // Externally managed connection: caller owns its lifecycle
            }
        };
    }

    static JdbcConnectionProvider fromJdbcUrl(String url, String username, String password) {
        Objects.requireNonNull(url, "url must not be null");
        return () -> username == null
                ? DriverManager.getConnection(url)
                : DriverManager.getConnection(url, username, password);
    }

    /**
     * Adapts any supported connection object: {@link JdbcConnectionProvider}, {@link DataSource}, or {@link Connection}.
     */
    static JdbcConnectionProvider adapt(Object source) {
        if (source == null) {
            return null;
        }

        if (source instanceof JdbcConnectionProvider provider) {
            return provider;
        }

        if (source instanceof DataSource ds) {
            return fromDataSource(ds);
        }

        if (source instanceof Connection conn) {
            return fromConnection(conn);
        }

        throw new IllegalArgumentException(
                "Unsupported JDBC connection source: " + source.getClass().getName()
                        + " (expected JdbcConnectionProvider, javax.sql.DataSource, or java.sql.Connection)"
        );
    }

    @FunctionalInterface
    interface SqlFunction<T, R> {
        R apply(T value) throws SQLException;
    }
}
