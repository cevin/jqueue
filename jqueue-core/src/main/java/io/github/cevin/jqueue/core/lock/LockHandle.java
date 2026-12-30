package io.github.cevin.jqueue.core.lock;

/** Persisted with the job so that only the acquiring dispatch can release this lease. */
public record LockHandle(String store, String key, String token) {
}
