package io.github.cevin.jqueue.core.lock;

/** Configuration of a named lock backend. */
public record LockStore(String driver, String connection, String prefix, String table, String className) {
}
