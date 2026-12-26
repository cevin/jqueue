package io.github.cevin.jqueue.core.serialization;

import io.github.cevin.jqueue.core.job.JobPayload;

/**
 * Serialization contract for job envelopes and user payloads.
 */
public interface JobSerializer {

    String serializePayload(JobPayload payload);

    JobPayload deserializePayload(String rawBody);

    String serializeData(Object data);

    <T> T deserializeData(String rawData, Class<T> type);
}
