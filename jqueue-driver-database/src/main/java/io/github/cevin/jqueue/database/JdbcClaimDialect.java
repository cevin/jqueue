package io.github.cevin.jqueue.database;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/** Shared dialect detection for job reservations and delayed-message claims. */
record JdbcClaimDialect(boolean skipLocked, boolean lockById) {

    static JdbcClaimDialect resolve(DatabaseMetaData metadata, boolean skipLocked) throws SQLException {
        return new JdbcClaimDialect(skipLocked, skipLocked && "H2".equals(metadata.getDatabaseProductName()));
    }

    String query(String select) {
        return skipLocked && !lockById ? select + " LIMIT ? FOR UPDATE SKIP LOCKED" : select;
    }

    void limit(PreparedStatement statement, int parameter, int count, int fallbackCount) throws SQLException {

        if (lockById) {
            statement.setFetchSize(64);
        } else if (skipLocked) {
            statement.setInt(parameter, count);
        } else {
            statement.setMaxRows(fallbackCount);
        }

    }

    // H2 can lock every matching row before sorting and limiting. Lock just the selected primary key instead.
    PreparedStatement rowLock(Connection connection, String table) throws SQLException {
        return lockById ? connection.prepareStatement("SELECT id FROM " + table + " WHERE id = ? FOR UPDATE SKIP LOCKED") : null;
    }

    boolean canClaim(PreparedStatement rowLock, long id) throws SQLException {

        if (rowLock == null) {
            return true;
        }

        rowLock.setLong(1, id);

        try (ResultSet result = rowLock.executeQuery()) {
            return result.next();
        }

    }

    static boolean supportsSkipLocked(DatabaseMetaData metadata) throws SQLException {

        int major = metadata.getDatabaseMajorVersion();
        int minor = metadata.getDatabaseMinorVersion();

        return switch (metadata.getDatabaseProductName()) {
            case "MySQL" -> major >= 8 && !metadata.getDatabaseProductVersion().contains("MariaDB");
            case "PostgreSQL" -> major > 9 || (major == 9 && minor >= 5);
            case "H2" -> major > 2 || (major == 2 && minor >= 2);
            default -> false;
        };

    }
}
