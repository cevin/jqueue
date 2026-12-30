package io.github.cevin.jqueue.core.job;

import io.github.cevin.jqueue.core.lock.LockHandle;
import io.github.cevin.jqueue.core.serialization.MalformedPayloadException;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Envelope serialized and transported by all queue drivers.
 * Mirrors Laravel's JSON job payload structure.
 */
public class JobPayload {

    public static final String META_TRACE_ID = "_jqueue_trace_id";
    public static final String META_UNIQUE_LOCK = "_jqueue_unique_lock";

    private transient MalformedPayloadException decodingError;
    private String id;
    private String handler;
    private String data;
    private String dataType;
    private String queue;
    private String connection;
    private LockHandle lock;
    private Integer maxTries;
    private long backoffSeconds;
    private long timeoutSeconds;
    private Instant pushedAt;
    private Instant availableAt;
    private Map<String, String> metadata;

    public JobPayload() {

        this.id = UUID.randomUUID().toString();
        this.backoffSeconds = 0L;
        this.timeoutSeconds = 60L;
        this.pushedAt = Instant.now();
        this.availableAt = this.pushedAt;
        this.metadata = new LinkedHashMap<>();

    }

    /** Retain a delivery for the worker's failure pipeline without trusting any malformed fields. */
    public static JobPayload malformed(MalformedPayloadException error) {

        JobPayload payload = new JobPayload();
        payload.decodingError = error;
        payload.maxTries = 1;
        return payload;

    }

    public MalformedPayloadException decodingError() {
        return decodingError;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getHandler() {
        return handler;
    }

    public void setHandler(String handler) {
        this.handler = handler;
    }

    public String getData() {
        return data;
    }

    public void setData(String data) {
        this.data = data;
    }

    public String getDataType() {
        return dataType;
    }

    public void setDataType(String dataType) {
        this.dataType = dataType;
    }

    public String getQueue() {
        return queue;
    }

    public void setQueue(String queue) {
        this.queue = queue;
    }

    public LockHandle getLock() {
        return lock;
    }

    public void setLock(LockHandle lock) {
        this.lock = lock;
    }

    public String getConnection() {
        return connection;
    }

    public void setConnection(String connection) {
        this.connection = connection;
    }

    public Integer getMaxTries() {
        return maxTries;
    }

    public void setMaxTries(Integer maxTries) {
        this.maxTries = maxTries;
    }

    public long getBackoffSeconds() {
        return backoffSeconds;
    }

    public void setBackoffSeconds(long backoffSeconds) {
        this.backoffSeconds = backoffSeconds;
    }

    public long getTimeoutSeconds() {
        return timeoutSeconds;
    }

    public void setTimeoutSeconds(long timeoutSeconds) {
        this.timeoutSeconds = timeoutSeconds;
    }

    public Instant getPushedAt() {
        return pushedAt;
    }

    public void setPushedAt(Instant pushedAt) {
        this.pushedAt = pushedAt;
    }

    public Instant getAvailableAt() {
        return availableAt;
    }

    public void setAvailableAt(Instant availableAt) {
        this.availableAt = availableAt;
    }

    public String getTraceId() {
        return getMetadata().get(META_TRACE_ID);
    }

    public Map<String, String> getMetadata() {
        return metadata == null ? Collections.emptyMap() : metadata;
    }

    public void setMetadata(Map<String, String> metadata) {
        this.metadata = metadata == null ? new LinkedHashMap<>() : new LinkedHashMap<>(metadata);
    }

    public static final class Builder {
        private final JobPayload payload = new JobPayload();

        public Builder id(String id) {

            payload.id = Objects.requireNonNull(id, "id must not be null");
            return this;

        }

        public Builder handler(String handler) {

            payload.handler = Objects.requireNonNull(handler, "handler must not be null");
            return this;

        }

        public Builder data(String data) {

            payload.data = data;
            return this;

        }

        public Builder dataType(String dataType) {

            payload.dataType = dataType;
            return this;

        }

        public Builder queue(String queue) {

            payload.queue = queue;
            return this;

        }

        public Builder lock(LockHandle lock) {

            payload.lock = lock;
            return this;

        }

        public Builder connection(String connection) {

            payload.connection = connection;
            return this;

        }

        public Builder maxTries(Integer maxTries) {

            payload.maxTries = maxTries == null ? null : Math.max(1, maxTries);
            return this;

        }

        public Builder backoffSeconds(long backoffSeconds) {

            payload.backoffSeconds = Math.max(0L, backoffSeconds);
            return this;

        }

        public Builder timeoutSeconds(long timeoutSeconds) {

            payload.timeoutSeconds = Math.max(1L, timeoutSeconds);
            return this;

        }

        public Builder pushedAt(Instant pushedAt) {

            payload.pushedAt = pushedAt;
            return this;

        }

        public Builder availableAt(Instant availableAt) {

            payload.availableAt = availableAt;
            return this;

        }

        public Builder metadata(Map<String, String> metadata) {

            payload.setMetadata(metadata);
            return this;

        }

        public Builder metadata(String key, String value) {

            payload.metadata.put(key, value);
            return this;

        }

        public JobPayload build() {

            if (payload.handler == null || payload.handler.isBlank()) {
                throw new IllegalArgumentException("JobPayload handler must not be blank");
            }

            if (payload.pushedAt == null) {
                payload.pushedAt = Instant.now();
            }

            if (payload.availableAt == null) {
                payload.availableAt = payload.pushedAt;
            }

            return payload;

        }
    }
}
