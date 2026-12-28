package io.github.cevin.jqueue.core.worker;

import java.time.Duration;

/**
 * Runtime options controlling a {@link QueueWorker}.
 */
public class WorkerOptions {

    private final int concurrency;
    private final Duration sleep;
    private final int maxTries;
    private final Duration backoff;
    private final boolean exponentialBackoff;
    private final int maxJobs;
    private final Duration shutdownTimeout;
    private final boolean virtualThreads;

    public WorkerOptions(int concurrency,
                         Duration sleep,
                         int maxTries,
                         Duration backoff,
                         boolean exponentialBackoff,
                         int maxJobs,
                         Duration shutdownTimeout) {
        this(concurrency, sleep, maxTries, backoff, exponentialBackoff, maxJobs, shutdownTimeout, false);
    }

    public WorkerOptions(int concurrency,
                         Duration sleep,
                         int maxTries,
                         Duration backoff,
                         boolean exponentialBackoff,
                         int maxJobs,
                         Duration shutdownTimeout,
                         boolean virtualThreads) {

        this.concurrency = Math.max(1, concurrency);
        this.sleep = (sleep == null || sleep.isNegative()) ? Duration.ofMillis(200) : sleep;
        this.maxTries = Math.max(1, maxTries);
        this.backoff = (backoff == null || backoff.isNegative()) ? Duration.ZERO : backoff;
        this.exponentialBackoff = exponentialBackoff;
        this.maxJobs = Math.max(0, maxJobs);
        this.shutdownTimeout = (shutdownTimeout == null || shutdownTimeout.isNegative())
                ? Duration.ofSeconds(10) : shutdownTimeout;
        this.virtualThreads = virtualThreads;

    }

    public static WorkerOptions defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public int getConcurrency() {
        return concurrency;
    }

    public Duration getSleep() {
        return sleep;
    }

    public int getMaxTries() {
        return maxTries;
    }

    public Duration getBackoff() {
        return backoff;
    }

    public boolean isExponentialBackoff() {
        return exponentialBackoff;
    }

    public int getMaxJobs() {
        return maxJobs;
    }

    public Duration getShutdownTimeout() {
        return shutdownTimeout;
    }

    public boolean isVirtualThreads() {
        return virtualThreads;
    }

    public static final class Builder {
        private int concurrency = 1;
        private Duration sleep = Duration.ofMillis(200);
        private int maxTries = 3;
        private Duration backoff = Duration.ZERO;
        private boolean exponentialBackoff = false;
        private int maxJobs = 0;
        private Duration shutdownTimeout = Duration.ofSeconds(10);
        private boolean virtualThreads = false;

        public Builder concurrency(int concurrency) {

            this.concurrency = concurrency;
            return this;

        }

        public Builder sleep(Duration sleep) {

            this.sleep = sleep;
            return this;

        }

        public Builder maxTries(int maxTries) {

            this.maxTries = maxTries;
            return this;

        }

        public Builder backoff(Duration backoff) {

            this.backoff = backoff;
            return this;

        }

        public Builder exponentialBackoff(boolean exponentialBackoff) {

            this.exponentialBackoff = exponentialBackoff;
            return this;

        }

        public Builder maxJobs(int maxJobs) {

            this.maxJobs = maxJobs;
            return this;

        }

        public Builder shutdownTimeout(Duration shutdownTimeout) {

            this.shutdownTimeout = shutdownTimeout;
            return this;

        }

        public Builder virtualThreads(boolean virtualThreads) {

            this.virtualThreads = virtualThreads;
            return this;

        }

        public WorkerOptions build() {

            return new WorkerOptions(
                    concurrency, sleep, maxTries, backoff, exponentialBackoff, maxJobs, shutdownTimeout, virtualThreads
            );

        }
    }
}
