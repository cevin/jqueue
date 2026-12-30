package io.github.cevin.jqueue.core.serialization;

import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.QueueException;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * Default JSON serializer backed by Jackson with Java Time support.
 * Subclass and override {@link #configureObjectMapper(ObjectMapper)} to customize serialization.
 */
public class JacksonJobSerializer implements JobSerializer {

    private final ObjectMapper objectMapper;

    public JacksonJobSerializer() {

        ObjectMapper mapper = defaultObjectMapper();
        configureObjectMapper(mapper);
        this.objectMapper = mapper;

    }

    public JacksonJobSerializer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public static ObjectMapper defaultObjectMapper() {

        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        mapper.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        return mapper;

    }

    protected void configureObjectMapper(ObjectMapper mapper) {
        // Extension point for subclasses
    }

    public ObjectMapper getObjectMapper() {
        return objectMapper;
    }

    @Override
    public String serializePayload(JobPayload payload) {

        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new QueueException("Failed to serialize job payload: " + payload.getId(), e);
        }

    }

    @Override
    public JobPayload deserializePayload(String rawBody) {

        try {
            return objectMapper.readValue(rawBody, JobPayload.class);
        } catch (JsonProcessingException e) {
            throw new MalformedPayloadException("Failed to deserialize job payload", e);
        }

    }

    @Override
    public String serializeData(Object data) {

        if (data == null) {
            return null;
        }

        if (data instanceof String s) {
            return s;
        }

        try {
            return objectMapper.writeValueAsString(data);
        } catch (JsonProcessingException e) {
            throw new QueueException("Failed to serialize job data of type " + data.getClass().getName(), e);
        }

    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T deserializeData(String rawData, Class<T> type) {

        if (rawData == null) {
            return null;
        }

        if (type == String.class) {
            return (T) rawData;
        }

        try {
            return objectMapper.readValue(rawData, type);
        } catch (JsonProcessingException e) {
            throw new QueueException("Failed to deserialize job data into " + type.getName(), e);
        }

    }
}
