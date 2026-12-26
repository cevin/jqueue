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

/**
 * Cloudflare Queues client built on pluggable {@link HttpTransport} (defaults to JDK 17 {@link JdkHttpTransport}).
 * Calls Cloudflare API v4:
 * {@code POST /client/v4/accounts/{accountId}/queues/{queueId}/messages[/batch|/pull|/ack]}.
 */
public class JdkCloudflareQueueClient implements CloudflareQueueClient {

    public static final String DEFAULT_BASE_URL = "https://api.cloudflare.com";

    private final String baseUrl;
    private final String accountId;
    private final String apiToken;
    private final Duration timeout;
    private final HttpTransport httpTransport;
    private final ObjectMapper objectMapper = new ObjectMapper();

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

        String normalizedBase = (baseUrl == null || baseUrl.isBlank()) ? DEFAULT_BASE_URL : baseUrl.trim();
        this.baseUrl = normalizedBase.endsWith("/")
                ? normalizedBase.substring(0, normalizedBase.length() - 1) : normalizedBase;
        this.accountId = Objects.requireNonNull(accountId, "accountId must not be null");
        this.apiToken = Objects.requireNonNull(apiToken, "apiToken must not be null");
        this.timeout = (timeout == null || timeout.isNegative() || timeout.isZero())
                ? Duration.ofSeconds(30) : timeout;
        this.httpTransport = httpTransport != null ? httpTransport : new JdkHttpTransport(this.timeout);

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
        req.put("body", body);

        if (delaySeconds > 0) {
            req.put("delay_seconds", delaySeconds);
        }

        JsonNode root = post(queueUrl(queueId, "/messages"), req);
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
            messages.add(Map.of("body", b));
        }

        post(queueUrl(queueId, "/messages/batch"), Map.of("messages", messages));

    }

    @Override
    public PulledMessage pullOne(String queueId, Duration visibilityTimeout) {

        long visibilityMs = (visibilityTimeout == null || visibilityTimeout.isNegative() || visibilityTimeout.isZero())
                ? 30000L : visibilityTimeout.toMillis();
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("batch_size", 1);
        req.put("visibility_timeout_ms", visibilityMs);

        JsonNode root = post(queueUrl(queueId, "/messages/pull"), req);
        JsonNode messages = root.path("result").path("messages");

        if (!messages.isArray() || messages.isEmpty()) {
            return null;
        }

        JsonNode m = messages.get(0);
        JsonNode bodyNode = m.path("body");
        String bodyStr = bodyNode.isTextual() ? bodyNode.asText() : bodyNode.toString();
        return new PulledMessage(
                m.path("id").asText(),
                m.path("lease_id").asText(),
                bodyStr,
                Math.max(1, m.path("attempts").asInt(1)),
                m.path("timestamp_ms").asLong(0L)
        );

    }

    @Override
    public void ack(String queueId, String leaseId) {

        post(queueUrl(queueId, "/messages/ack"), Map.of(
                "acks", List.of(Map.of("lease_id", leaseId))
        ));

    }

    @Override
    public void retry(String queueId, String leaseId, Duration delay) {

        Map<String, Object> retryEntry = new LinkedHashMap<>();
        retryEntry.put("lease_id", leaseId);
        int delaySeconds = CloudflareQueueClient.normalizeDelaySeconds(delay);

        if (delaySeconds > 0) {
            retryEntry.put("delay_seconds", delaySeconds);
        }

        post(queueUrl(queueId, "/messages/ack"), Map.of(
                "retries", List.of(retryEntry)
        ));

    }

    protected JsonNode post(String url, Object body) {

        try {

            String json = objectMapper.writeValueAsString(body);
            HttpTransport.HttpResponseData response = httpTransport.execute(
                    new HttpTransport.HttpRequestData(
                            "POST",
                            url,
                            Map.of(
                                    "Authorization", "Bearer " + apiToken,
                                    "Content-Type", "application/json"
                            ),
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
