package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.QueueServiceProvider;

import javax.sql.DataSource;
import java.sql.Connection;

/**
 * Laravel-style service provider for registering the {@code database} driver
 * and optionally replacing the {@link io.github.cevin.jqueue.core.failed.FailedJobProvider}.
 */
public class DatabaseQueueServiceProvider implements QueueServiceProvider {

    private final JdbcConnectionProvider connectionProvider;
    private final DatabaseJobStore jobStore;
    private final boolean useAsFailedJobProvider;

    public DatabaseQueueServiceProvider() {

        this((JdbcConnectionProvider) null, null, false);
    }

    public DatabaseQueueServiceProvider(DataSource dataSource, boolean useAsFailedJobProvider) {

        this(dataSource == null ? null : JdbcConnectionProvider.fromDataSource(dataSource), null, useAsFailedJobProvider);
    }

    public DatabaseQueueServiceProvider(Connection connection, boolean useAsFailedJobProvider) {

        this(connection == null ? null : JdbcConnectionProvider.fromConnection(connection), null, useAsFailedJobProvider);
    }

    public DatabaseQueueServiceProvider(JdbcConnectionProvider connectionProvider, boolean useAsFailedJobProvider) {

        this(connectionProvider, null, useAsFailedJobProvider);
    }

    public DatabaseQueueServiceProvider(DatabaseJobStore jobStore) {

        this(null, jobStore, false);
    }

    public DatabaseQueueServiceProvider(JdbcConnectionProvider connectionProvider,
                                        DatabaseJobStore jobStore,
                                        boolean useAsFailedJobProvider) {

        this.connectionProvider = connectionProvider;
        this.jobStore = jobStore;
        this.useAsFailedJobProvider = useAsFailedJobProvider;
    }

    @Override
    public void register(QueueManager manager) {

        manager.addConnector("database", createConnector(manager));

        if (useAsFailedJobProvider && connectionProvider != null) {
            manager.setFailedJobProvider(new DatabaseFailedJobProvider(connectionProvider));
        }
    }

    protected DatabaseConnector createConnector(QueueManager manager) {

        return new DatabaseConnector(manager, connectionProvider, jobStore);
    }
}
