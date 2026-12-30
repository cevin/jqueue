package io.github.cevin.jqueue.core.lock;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Resolve named providers lazily so unused lock stores never open a connection. */
public final class LockRegistry {

    private record Target(String connection, String queue) {
    }

    private final QueueManager manager;
    private final Map<String, LockStore> stores = new ConcurrentHashMap<>();
    private final Map<String, JobLockProvider> providers = new ConcurrentHashMap<>();
    private final Map<Target, LockOptions> overrides = new ConcurrentHashMap<>();
    private LockOptions defaults = LockOptions.EMPTY;

    public LockRegistry(QueueManager manager) {
        this.manager = manager;
    }

    public void defaults(LockOptions options) {
        defaults = LockOptions.EMPTY.overrideWith(options);
    }

    public void configure(String connection, String queue, LockOptions options) {

        if (options != null) {
            overrides.put(new Target(connection, queue), options);
        }

    }

    public void register(String name, LockStore store) {

        stores.put(name, store);
        providers.remove(name);

    }

    public void register(String name, JobLockProvider provider) {

        stores.remove(name);
        providers.put(name, provider);

    }

    public void invalidate(String connection) {

        stores.forEach((name, store) -> {
            if (connection.equals(store.connection())) {
                providers.remove(name);
            }
        });

    }

    public LockOptions options(String connection, String queue, LockOptions task) {

        QueueConnectionConfig config = manager.getConnectionConfig(connection);
        LockOptions base = defaults;

        if (config != null && config.hasOption("lockProvider", "lockProviderClass")) {
            base = new LockOptions(null, base.name(), base.ttlSeconds());
        }

        return base.overrideWith(overrides.get(new Target(connection, null)))
                .overrideWith(overrides.get(new Target(connection, queue)))
                .overrideWith(task);

    }

    public JobLockProvider provider(String connection, String store) {

        if (store == null || store.isBlank()) {
            return manager.resolveJobLockProvider(connection);
        }

        return providers.computeIfAbsent(store, this::create);

    }

    private JobLockProvider create(String name) {

        LockStore store = stores.get(name);

        if (store == null) {
            throw new QueueException("Unknown lock store: " + name);
        }

        if (store.className() != null && !store.className().isBlank()) {
            QueueConnectionConfig config = store.connection() == null ? null : manager.getConnectionConfig(store.connection());

            if (store.connection() != null && config == null) {
                throw new QueueException("Unknown lock connection: " + store.connection());
            }

            return manager.createAdapter(config, store.className(), JobLockProvider.class);
        }

        if ("memory".equals(store.driver())) {
            return new InMemoryJobLockProvider();
        }

        if (store.connection() == null || store.connection().isBlank()
                || !(manager.connection(store.connection()) instanceof LockProviderFactory factory)) {
            throw new QueueException("Lock store requires a compatible connection: " + name);
        }

        return factory.createLockProvider(store);

    }
}
