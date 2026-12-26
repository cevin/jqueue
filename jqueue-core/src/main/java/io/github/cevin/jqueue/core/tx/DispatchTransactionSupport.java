package io.github.cevin.jqueue.core.tx;

/**
 * Abstraction for deferring job dispatch until the enclosing transaction commits
 * (mirrors Laravel's {@code afterCommit}).
 * Spring Boot starter automatically plugs in {@code TransactionSynchronizationManager}.
 */
@FunctionalInterface
public interface DispatchTransactionSupport {

    /**
     * Executes {@code action} after the active transaction commits, or immediately if no
     * transaction is active.
     */
    void runAfterCommit(Runnable action);

    static DispatchTransactionSupport immediate() {
        return Runnable::run;
    }
}
