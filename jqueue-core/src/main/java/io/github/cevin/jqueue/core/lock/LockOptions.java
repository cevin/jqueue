package io.github.cevin.jqueue.core.lock;

/** Per-field overrides, from the dispatch down to the global defaults. */
public record LockOptions(String store, String name, Long ttlSeconds) {

    public static final LockOptions EMPTY = new LockOptions(null, null, null);

    public LockOptions overrideWith(LockOptions options) {

        if (options == null) {
            return this;
        }

        return new LockOptions(
                options.store == null || options.store.isBlank() ? store : options.store,
                options.name == null || options.name.isBlank() ? name : options.name,
                options.ttlSeconds == null ? ttlSeconds : options.ttlSeconds);

    }
}
