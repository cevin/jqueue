package io.github.cevin.jqueue.core.queue;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Configuration descriptor for a named queue connection.
 */
public class QueueConnectionConfig {

    private final String name;
    private final String driver;
    private final String defaultQueue;
    private final Duration retryAfter;
    private final Map<String, Object> options;

    public QueueConnectionConfig(String name,
                                 String driver,
                                 String defaultQueue,
                                 Duration retryAfter,
                                 Map<String, Object> options) {

        this.name = Objects.requireNonNull(name, "connection name must not be null");
        this.driver = Objects.requireNonNull(driver, "driver must not be null");
        this.defaultQueue = (defaultQueue == null || defaultQueue.isBlank()) ? "default" : defaultQueue;
        this.retryAfter = (retryAfter == null || retryAfter.isNegative()) ? Duration.ofSeconds(90) : retryAfter;
        this.options = options == null ? new LinkedHashMap<>() : new LinkedHashMap<>(options);

    }

    public static Builder builder(String name, String driver) {
        return new Builder(name, driver);
    }

    public String getName() {
        return name;
    }

    public String getDriver() {
        return driver;
    }

    public String getDefaultQueue() {
        return defaultQueue;
    }

    public Duration getRetryAfter() {
        return retryAfter;
    }

    public Map<String, Object> getOptions() {
        return Collections.unmodifiableMap(options);
    }

    public Object getOption(String key) {
        return options.get(key);
    }

    @SuppressWarnings("unchecked")
    public <T> T getOption(String key, Class<T> type) {

        Object value = options.get(key);

        if (value != null && type.isInstance(value)) {
            return (T) value;
        }

        return null;

    }

    public boolean hasOption(String... keys) {

        for (String key : keys) {
            Object value = options.get(key);

            if (value != null && (!(value instanceof String text) || !text.isBlank())) {
                return true;
            }
        }

        return false;

    }

    public String getString(String key, String defaultValue) {

        Object value = options.get(key);
        return value == null ? defaultValue : String.valueOf(value);

    }

    public int getInt(String key, int defaultValue) {

        Object value = options.get(key);

        if (value instanceof Number number) {
            return number.intValue();
        }

        if (value instanceof String s && !s.isBlank()) {
            return Integer.parseInt(s.trim());
        }

        return defaultValue;

    }

    public long getLong(String key, long defaultValue) {

        Object value = options.get(key);

        if (value instanceof Number number) {
            return number.longValue();
        }

        if (value instanceof String s && !s.isBlank()) {
            return Long.parseLong(s.trim());
        }

        return defaultValue;

    }

    public boolean getBoolean(String key, boolean defaultValue) {

        Object value = options.get(key);

        if (value instanceof Boolean b) {
            return b;
        }

        if (value instanceof String s && !s.isBlank()) {
            return Boolean.parseBoolean(s.trim());
        }

        return defaultValue;

    }

    public Duration getDuration(String key, Duration defaultValue) {

        Object value = options.get(key);

        if (value instanceof Duration d) {
            return d;
        }

        if (value instanceof Number n) {
            return Duration.ofSeconds(n.longValue());
        }

        if (value instanceof String s && !s.isBlank()) {
            String trimmed = s.trim();

            if (trimmed.startsWith("PT") || trimmed.startsWith("P")) {
                return Duration.parse(trimmed);
            }

            return Duration.ofSeconds(Long.parseLong(trimmed));
        }

        return defaultValue;

    }

    public static final class Builder {
        private final String name;
        private final String driver;
        private String defaultQueue = "default";
        private Duration retryAfter = Duration.ofSeconds(90);
        private final Map<String, Object> options = new LinkedHashMap<>();

        private Builder(String name, String driver) {

            this.name = name;
            this.driver = driver;

        }

        public Builder defaultQueue(String defaultQueue) {

            this.defaultQueue = defaultQueue;
            return this;

        }

        public Builder retryAfter(Duration retryAfter) {

            this.retryAfter = retryAfter;
            return this;

        }

        public Builder option(String key, Object value) {

            this.options.put(key, value);
            return this;

        }

        public Builder options(Map<String, ?> map) {

            if (map != null) {
                this.options.putAll(map);
            }

            return this;

        }

        public QueueConnectionConfig build() {
            return new QueueConnectionConfig(name, driver, defaultQueue, retryAfter, options);
        }
    }
}
