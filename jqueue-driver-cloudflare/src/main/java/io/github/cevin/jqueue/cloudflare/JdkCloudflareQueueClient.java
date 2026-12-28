package io.github.cevin.jqueue.cloudflare;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.cevin.jqueue.core.http.HttpTransport;
import io.github.cevin.jqueue.core.http.JdkHttpTransport;
import io.github.cevin.jqueue.core.QueueException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Cloudflare Queues client built on pluggable {@link HttpTransport} (defaults to JDK 17 {@link JdkHttpTransport}).
 * Calls Cloudflare API v4:
 * {@code POST /client/v4/accounts/{accountId}/queues/{queueId}/messages[/batch|/pull|/ack]}.
 */
public class JdkCloudflareQueueClient implements CloudflareQueueClient {

    public static final String DEFAULT_BASE_URL = "https://api.cloudflare.com";
    public static final String DEFAULT_CONTENT_TYPE = "text";

    private final String baseUrl;
    private final String accountId;
    private final String apiToken;
    private final String authEmail;
    private final String authKey;
    private final String contentType;
    private final Duration timeout;
    private final HttpTransport httpTransport;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Map<String, Long> lastBacklogCounts = new ConcurrentHashMap<>();

    public JdkCloudflareQueueClient(String accountId, String apiToken) {
        this(DEFAULT_BASE_URL, accountId, apiToken, Duration.ofSeconds(30), null);
    }

    public JdkCloudflareQueueClient(String baseUrl, String accountId, String apiToken, Duration timeout) {
        this(baseUrl, accountId, apiToken, timeout, null);
    }

    public JdkCloudflareQueueClient(String baseUrl,
                                    String accountId,
                                    String apiToken,
                                    Duration timeout,
                                    HttpTransport httpTransport) {
        this(baseUrl, accountId, apiToken, null, null, DEFAULT_CONTENT_TYPE, timeout, httpTransport);
    }

    public JdkCloudflareQueueClient(String baseUrl,
                                    String accountId,
                                    String apiToken,
                                    String authEmail,
                                    String authKey,
                                    String contentType,
                                    Duration timeout,
                                    HttpTransport httpTransport) {

        String normalizedBase = (baseUrl == null || baseUrl.isBlank()) ? DEFAULT_BASE_URL : baseUrl.trim();
        this.baseUrl = normalizedBase.endsWith("/")
                ? normalizedBase.substring(0, normalizedBase.length() - 1) : normalizedBase;
        this.accountId = Objects.requireNonNull(accountId, "accountId must not be null");
        this.apiToken = normalizeOptional(apiToken);
        this.authEmail = normalizeOptional(authEmail);
        this.authKey = normalizeOptional(authKey);

        if (this.apiToken == null && (this.authEmail == null || this.authKey == null)) {
            throw new QueueException("Cloudflare Queues requires either 'apiToken' or both 'authEmail' and 'authKey'");
        }

        String normalizedType = (contentType == null || contentType.isBlank())
                ? DEFAULT_CONTENT_TYPE : contentType.trim().toLowerCase();

        if (!"text".equals(normalizedType) && !"json".equals(normalizedType)) {
            throw new QueueException("Cloudflare Queues 'contentType' must be 'text' or 'json', got: " + contentType);
        }

        this.contentType = normalizedType;
        this.timeout = (timeout == null || timeout.isNegative() || timeout.isZero())
                ? Duration.ofSeconds(30) : timeout;
        this.httpTransport = httpTransport != null ? httpTransport : new JdkHttpTransport(this.timeout);

    }

    private static String normalizeOptional(String value) {
        return (value == null || value.isBlank()) ? null : value.trim();
    }

    public HttpTransport getHttpTransport() {
        return httpTransport;
    }

    private String queueUrl(String queueId, String suffix) {
        return baseUrl + "/client/v4/accounts/" + accountId + "/queues/" + queueId + suffix;
    }

    @Override
    public String sendMessage(String queueId, String body, int delaySeconds) {

        Map<String, Object> req = new LinkedHashMap<>();
        req.put("body", encodeBody(body));
        req.put("content_type", contentType);

        if (delaySeconds > 0) {
            req.put("delay_seconds", delaySeconds);
        }

        JsonNode root = post(queueUrl(queueId, "/messages"), req);
        recordBacklogMetrics(queueId, root);
        String msgId = root.path("result").path("message_id").asText("");
        return msgId.isBlank() ? null : msgId;

    }

    @Override
    public void sendBatch(String queueId, List<String> bodies) {

        if (bodies == null || bodies.isEmpty()) {
            return;
        }

        List<Map<String, Object>> messages = new ArrayList<>(bodies.size());

        for (String b : bodies) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("body", encodeBody(b));
            item.put("content_type", contentType);
            messages.add(item);
        }

        JsonNode root = post(queueUrl(queueId, "/messages/batch"), Map.of("messages", messages));
        recordBacklogMetrics(queueId, root);

    }

    @Override
    public PulledMessage pullOne(String queueId, Duration visibilityTimeout) {

        List<PulledMessage> batch = pullBatch(queueId, visibilityTimeout, 1);
        return batch.isEmpty() ? null : batch.get(0);

    }

    @Override
    public List<PulledMessage> pullBatch(String queueId, Duration visibilityTimeout, int batchSize) {

        long visibilityMs = (visibilityTimeout == null || visibilityTimeout.isNegative() || visibilityTimeout.isZero())
                ? 30000L : visibilityTimeout.toMillis();
        int clampedBatch = Math.max(1, Math.min(MAX_PULL_BATCH_SIZE, batchSize));
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("batch_size", clampedBatch);
        req.put("visibility_timeout_ms", visibilityMs);

        JsonNode root = post(queueUrl(queueId, "/messages/pull"), req);
        recordBacklogMetrics(queueId, root);
        JsonNode messages = root.path("result").path("messages");

        if (!messages.isArray() || messages.isEmpty()) {
            return List.of();
        }

        List<PulledMessage> pulled = new ArrayList<>(messages.size());

        for (JsonNode m : messages) {
            pulled.add(parsePulledMessage(m));
        }

        return pulled;

    }

    private PulledMessage parsePulledMessage(JsonNode m) {

        JsonNode bodyNode = m.path("body");
        String bodyStr = bodyNode.isTextual() ? bodyNode.asText() : bodyNode.toString();
        // Cloudflare Queues reports 0-based attempts (0 on first delivery); convert to JQueue's 1-based count
        int rawAttempts = m.path("attempts").asInt(0);
        int attempts = Math.max(1, rawAttempts + 1);
        return new PulledMessage(
                m.path("id").asText(),
                m.path("lease_id").asText(),
                bodyStr,
                attempts,
                m.path("timestamp_ms").asLong(0L)
        );

    }

    @Override
    public void ack(String queueId, String leaseId) {

        JsonNode root = post(queueUrl(queueId, "/messages/ack"), Map.of(
                "acks", List.of(Map.of("lease_id", leaseId))
        ));
        recordBacklogMetrics(queueId, root);

    }

    @Override
    public void retry(String queueId, String leaseId, Duration delay) {

        Map<String, Object> retryEntry = new LinkedHashMap<>();
        retryEntry.put("lease_id", leaseId);
        int delaySeconds = CloudflareQueueClient.normalizeDelaySeconds(delay);

        if (delaySeconds > 0) {
            retryEntry.put("delay_seconds", delaySeconds);
        }

        JsonNode root = post(queueUrl(queueId, "/messages/ack"), Map.of(
                "retries", List.of(retryEntry)
        ));
        recordBacklogMetrics(queueId, root);

    }

    @Override
    public long getBacklogCount(String queueId) {
        return lastBacklogCounts.getOrDefault(queueId, -1L);
    }

    private Object encodeBody(String body) {

        if (!"json".equals(contentType)) {
            return body;
        }

        try {
            return objectMapper.readTree(body);
        } catch (Exception e) {
            throw new QueueException("Failed to parse message body as JSON for Cloudflare content_type='json'", e);
        }

    }

    private void recordBacklogMetrics(String queueId, JsonNode root) {

        if (root == null) {
            return;
        }

        JsonNode result = root.path("result");
        JsonNode backlogCount = result.path("metadata").path("metrics").path("backlog_count");

        if (backlogCount.isNumber()) {
            lastBacklogCounts.put(queueId, backlogCount.asLong());
            return;
        }

        JsonNode pullBacklog = result.path("message_backlog_count");

        if (pullBacklog.isNumber()) {
            lastBacklogCounts.put(queueId, pullBacklog.asLong());
        }

    }

    protected JsonNode post(String url, Object body) {

        try {

            String json = objectMapper.writeValueAsString(body);
            Map<String, String> headers = new LinkedHashMap<>();
            headers.put("Content-Type", "application/json");

            if (apiToken != null) {
                headers.put("Authorization", "Bearer " + apiToken);
            } else {
                headers.put("X-Auth-Email", authEmail);
                headers.put("X-Auth-Key", authKey);
            }

            HttpTransport.HttpResponseData response = httpTransport.execute(
                    new HttpTransport.HttpRequestData(
                            "POST",
                            url,
                            headers,
                            json,
                            timeout
                    )
            );

            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new QueueException("Cloudflare Queues HTTP " + response.statusCode() + ": " + response.body());
            }

            JsonNode root = response.body() == null || response.body().isBlank()
                    ? objectMapper.createObjectNode()
                    : objectMapper.readTree(response.body());

            if (root.has("success") && !root.path("success").asBoolean(true)) {
                throw new QueueException("Cloudflare Queues API error: " + response.body());
            }

            return root;

        } catch (QueueException e) {
            throw e;
        } catch (Exception e) {
            throw new QueueException("Cloudflare Queues request failed: " + url, e);
        }

    }
}
