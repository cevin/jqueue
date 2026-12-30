package io.github.cevin.jqueue.core.lock;

/** Implemented by queues that can lend their existing client to a lock provider. */
public interface LockProviderFactory {

    JobLockProvider createLockProvider(LockStore store);
}
