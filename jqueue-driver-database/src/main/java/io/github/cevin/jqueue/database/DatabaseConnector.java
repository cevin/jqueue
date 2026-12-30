package io.github.cevin.jqueue.database;

import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.spi.QueueConnector;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;

import javax.sql.DataSource;
import java.sql.Connection;

/**
 * Connector for {@link DatabaseQueue}.
 * Uses the configured {@link DatabaseJobStore} or defaults to {@link JdbcDatabaseJobStore}.
 */
public class DatabaseConnector implements QueueConnector {

    private final QueueManager queueManager;
    private final JdbcConnectionProvider defaultConnectionProvider;
    private final DatabaseJobStore defaultJobStore;

    public DatabaseConnector(QueueManager queueManager) {
        this(queueManager, (JdbcConnectionProvider) null, null);
    }

    public DatabaseConnector(QueueManager queueManager, DataSource defaultDataSource) {
        this(queueManager, defaultDataSource == null ? null : JdbcConnectionProvider.fromDataSource(defaultDataSource), null);
    }

    public DatabaseConnector(QueueManager queueManager, Connection defaultConnection) {
        this(queueManager, defaultConnection == null ? null : JdbcConnectionProvider.fromConnection(defaultConnection), null);
    }

    public DatabaseConnector(QueueManager queueManager, JdbcConnectionProvider defaultConnectionProvider) {
        this(queueManager, defaultConnectionProvider, null);
    }

    public DatabaseConnector(QueueManager queueManager,
                             JdbcConnectionProvider defaultConnectionProvider,
                             DatabaseJobStore defaultJobStore) {

        this.queueManager = queueManager;
        this.defaultConnectionProvider = defaultConnectionProvider;
        this.defaultJobStore = defaultJobStore;

    }

    @Override
    public Queue connect(QueueConnectionConfig config) {

        DatabaseJobStore jobStore = resolveJobStore(config);
        return createQueue(config, jobStore);

    }

    @Override
    public void validateConfig(QueueConnectionConfig config) {
        queueManager.validateAdapter(config, "jobStore", DatabaseJobStore.class);
    }

    @Override
    public <T> T createAdapter(QueueConnectionConfig config, Class<T> type) throws ReflectiveOperationException {

        if (type == JdbcDatabaseJobStore.class) {
            return type.cast(jdbcStore(config));
        }

        if (type == DatabaseFailedJobProvider.class) {
            return type.cast(new DatabaseFailedJobProvider(resolveConnectionProvider(config),
                    config.getString("failedTable", DatabaseFailedJobProvider.DEFAULT_FAILED_JOBS_TABLE)));
        }

        try {
            return type.getConstructor(JdbcConnectionProvider.class).newInstance(resolveConnectionProvider(config));
        } catch (NoSuchMethodException e) {
            return QueueConnector.super.createAdapter(config, type);
        }

    }

    protected DatabaseJobStore resolveJobStore(QueueConnectionConfig config) {

        DatabaseJobStore optionStore = config.getOption("jobStore", DatabaseJobStore.class);

        if (optionStore != null) {
            return optionStore;
        }

        validateConfig(config);

        if (config.hasOption("jobStoreClass")) {
            return queueManager.createAdapter(config, config.getString("jobStoreClass", null), DatabaseJobStore.class);
        }

        if (defaultJobStore != null && !config.hasOption("connectionProvider", "connection", "dataSource", "url")) {
            return defaultJobStore;
        }

        return jdbcStore(config);

    }

    private JdbcDatabaseJobStore jdbcStore(QueueConnectionConfig config) {

        JdbcConnectionProvider provider = resolveConnectionProvider(config);
        String table = config.getString("table", JdbcDatabaseJobStore.DEFAULT_JOBS_TABLE);
        return new JdbcDatabaseJobStore(provider, table);

    }

    protected Queue createQueue(QueueConnectionConfig config, DatabaseJobStore jobStore) {

        return new DatabaseQueue(
                config.getName(),
                config.getDefaultQueue(),
                config.getRetryAfter(),
                queueManager.getSerializer(),
                jobStore
        );

    }

    protected JdbcConnectionProvider resolveConnectionProvider(QueueConnectionConfig config) {

        Object providerOpt = config.getOption("connectionProvider");

        if (providerOpt != null) {
            return JdbcConnectionProvider.adapt(providerOpt);
        }

        Object connOpt = config.getOption("connection");

        if (connOpt != null) {
            return JdbcConnectionProvider.adapt(connOpt);
        }

        Object dsOpt = config.getOption("dataSource");

        if (dsOpt != null) {
            return JdbcConnectionProvider.adapt(dsOpt);
        }

        String url = config.getString("url", null);

        if (url != null && !url.isBlank()) {
            String username = config.getString("username", null);
            String password = config.getString("password", null);
            return JdbcConnectionProvider.fromJdbcUrl(url, username, password);
        }

        if (defaultConnectionProvider != null) {
            return defaultConnectionProvider;
        }

        throw new QueueException(
                "Database queue requires 'jobStore', 'connectionProvider', 'connection', 'dataSource', or 'url' option"
        );

    }
}
