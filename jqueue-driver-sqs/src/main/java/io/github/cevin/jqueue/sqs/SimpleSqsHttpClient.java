package io.github.cevin.jqueue.sqs;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.cevin.jqueue.core.http.HttpTransport;
import io.github.cevin.jqueue.core.http.JdkHttpTransport;
import io.github.cevin.jqueue.core.QueueException;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Lightweight, zero-AWS-SDK SQS client built on {@link HttpTransport} (defaults to JDK 17
 * {@link JdkHttpTransport}) and native AWS Signature Version 4 ({@code AWS4-HMAC-SHA256})
 * using the SQS JSON 1.0 protocol. Compatible with AWS SQS, LocalStack, and ElasticMQ.
 */
public class SimpleSqsHttpClient implements SqsOperations {

    private static final String SERVICE = "sqs";
    private static final String ALGORITHM = "AWS4-HMAC-SHA256";
    private static final String CONTENT_TYPE = "application/x-amz-json-1.0";
    private static final DateTimeFormatter AMZ_DATE_FMT = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")
            .withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter DATE_STAMP_FMT = DateTimeFormatter.ofPattern("yyyyMMdd")
            .withZone(ZoneOffset.UTC);

    private final String accessKey;
    private final String secretKey;
    private final String sessionToken;
    private final String region;
    private final URI endpoint;
    private final Duration timeout;
    private final HttpTransport httpTransport;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public SimpleSqsHttpClient(String accessKey, String secretKey, String region) {
        this(accessKey, secretKey, null, region, null, null, null);
    }

    public SimpleSqsHttpClient(String accessKey,
                               String secretKey,
                               String sessionToken,
                               String region,
                               String endpointOverride,
                               Duration timeout) {
        this(accessKey, secretKey, sessionToken, region, endpointOverride, timeout, null);
    }

    public SimpleSqsHttpClient(String accessKey,
                               String secretKey,
                               String sessionToken,
                               String region,
                               String endpointOverride,
                               Duration timeout,
                               HttpTransport httpTransport) {

        this.accessKey = Objects.requireNonNull(accessKey, "accessKey must not be null");
        this.secretKey = Objects.requireNonNull(secretKey, "secretKey must not be null");
        this.sessionToken = sessionToken;
        this.region = (region == null || region.isBlank()) ? "us-east-1" : region;
        String base = (endpointOverride == null || endpointOverride.isBlank())
                ? "https://sqs." + this.region + ".amazonaws.com/"
                : endpointOverride;
        this.endpoint = URI.create(base);
        this.timeout = (timeout == null || timeout.isNegative() || timeout.isZero())
                ? Duration.ofSeconds(30) : timeout;
        this.httpTransport = httpTransport != null ? httpTransport : new JdkHttpTransport(this.timeout);

    }

    public HttpTransport getHttpTransport() {
        return httpTransport;
    }

    @Override
    public String getQueueUrl(String queueName) {

        JsonNode root = call("AmazonSQS.GetQueueUrl", Map.of("QueueName", queueName));
        return root.path("QueueUrl").asText();

    }

    @Override
    public String sendMessage(String queueUrl, String messageBody, int delaySeconds) {

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("QueueUrl", queueUrl);
        body.put("MessageBody", messageBody);

        if (delaySeconds > 0) {
            body.put("DelaySeconds", delaySeconds);
        }

        JsonNode root = call("AmazonSQS.SendMessage", body);
        return root.path("MessageId").asText();

    }

    @Override
    public ReceivedMessage receiveOne(String queueUrl, int waitTimeSeconds) {

        List<ReceivedMessage> batch = receiveBatch(queueUrl, waitTimeSeconds, 1);
        return batch.isEmpty() ? null : batch.get(0);

    }

    @Override
    public List<ReceivedMessage> receiveBatch(String queueUrl, int waitTimeSeconds, int maxMessages) {

        int clampedWait = Math.max(0, Math.min(20, waitTimeSeconds));
        int clampedBatch = Math.max(1, Math.min(MAX_RECEIVE_BATCH_SIZE, maxMessages));
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("QueueUrl", queueUrl);
        body.put("MaxNumberOfMessages", clampedBatch);
        body.put("WaitTimeSeconds", clampedWait);
        body.put("MessageSystemAttributeNames", List.of("ApproximateReceiveCount"));

        Duration effectiveTimeout = clampedWait > 0
                ? Duration.ofSeconds(Math.max(timeout.toSeconds(), clampedWait + 5L))
                : timeout;
        JsonNode root = call("AmazonSQS.ReceiveMessage", body, effectiveTimeout);
        JsonNode messages = root.path("Messages");

        if (!messages.isArray() || messages.isEmpty()) {
            return List.of();
        }

        List<ReceivedMessage> received = new ArrayList<>(messages.size());

        for (JsonNode m : messages) {
            received.add(parseReceivedMessage(m));
        }

        return received;

    }

    private ReceivedMessage parseReceivedMessage(JsonNode m) {

        int attempts = 1;
        String countStr = m.path("Attributes").path("ApproximateReceiveCount").asText("");

        if (!countStr.isBlank()) {
            try {
                attempts = Math.max(1, Integer.parseInt(countStr.trim()));
            } catch (NumberFormatException ignored) {
            }
        }

        return new ReceivedMessage(
                m.path("MessageId").asText(),
                m.path("ReceiptHandle").asText(),
                m.path("Body").asText(),
                attempts
        );

    }

    @Override
    public void deleteMessage(String queueUrl, String receiptHandle) {

        call("AmazonSQS.DeleteMessage", Map.of(
                "QueueUrl", queueUrl,
                "ReceiptHandle", receiptHandle
        ));

    }

    @Override
    public void changeMessageVisibility(String queueUrl, String receiptHandle, Duration visibilityTimeout) {

        int seconds = (int) Math.min(43200L, Math.max(0L, visibilityTimeout.toSeconds()));
        call("AmazonSQS.ChangeMessageVisibility", Map.of(
                "QueueUrl", queueUrl,
                "ReceiptHandle", receiptHandle,
                "VisibilityTimeout", seconds
        ));

    }

    @Override
    public long getQueueSize(String queueUrl) {

        JsonNode root = call("AmazonSQS.GetQueueAttributes", Map.of(
                "QueueUrl", queueUrl,
                "AttributeNames", List.of(
                        "ApproximateNumberOfMessages",
                        "ApproximateNumberOfMessagesDelayed",
                        "ApproximateNumberOfMessagesNotVisible"
                )
        ));
        JsonNode attrs = root.path("Attributes");
        return attrs.path("ApproximateNumberOfMessages").asLong(0L)
                + attrs.path("ApproximateNumberOfMessagesDelayed").asLong(0L)
                + attrs.path("ApproximateNumberOfMessagesNotVisible").asLong(0L);

    }

    private JsonNode call(String target, Map<String, Object> body) {
        return call(target, body, timeout);
    }

    private JsonNode call(String target, Map<String, Object> body, Duration requestTimeout) {

        try {

            String json = objectMapper.writeValueAsString(body);
            String responseBody = executeRequest(target, json, requestTimeout);
            return responseBody == null || responseBody.isBlank()
                    ? objectMapper.createObjectNode()
                    : objectMapper.readTree(responseBody);

        } catch (QueueException e) {
            throw e;
        } catch (Exception e) {
            throw new QueueException("SimpleSqsHttpClient failed on " + target, e);
        }

    }

    /**
     * Executes a signed SQS JSON 1.0 POST request.
     * Override this method to plug in OkHttp or custom interceptors.
     */
    protected String executeRequest(String target, String jsonBody) throws Exception {
        return executeRequest(target, jsonBody, timeout);
    }

    /**
     * Executes a signed SQS JSON 1.0 POST request with an explicit per-request timeout
     * (used to leave headroom above SQS long-poll {@code WaitTimeSeconds}).
     */
    protected String executeRequest(String target, String jsonBody, Duration requestTimeout) throws Exception {

        Instant now = Instant.now();
        String amzDate = AMZ_DATE_FMT.format(now);
        String dateStamp = DATE_STAMP_FMT.format(now);
        String host = endpoint.getPort() > 0
                ? endpoint.getHost() + ":" + endpoint.getPort()
                : endpoint.getHost();
        String canonicalUri = (endpoint.getRawPath() == null || endpoint.getRawPath().isEmpty())
                ? "/" : endpoint.getRawPath();
        String payloadHash = sha256Hex(jsonBody);

        StringBuilder canonicalHeaders = new StringBuilder();
        StringBuilder signedHeaders = new StringBuilder();
        canonicalHeaders.append("content-type:").append(CONTENT_TYPE).append('\n');
        signedHeaders.append("content-type");
        canonicalHeaders.append("host:").append(host).append('\n');
        signedHeaders.append(";host");
        canonicalHeaders.append("x-amz-date:").append(amzDate).append('\n');
        signedHeaders.append(";x-amz-date");

        if (sessionToken != null && !sessionToken.isBlank()) {
            canonicalHeaders.append("x-amz-security-token:").append(sessionToken).append('\n');
            signedHeaders.append(";x-amz-security-token");
        }

        canonicalHeaders.append("x-amz-target:").append(target).append('\n');
        signedHeaders.append(";x-amz-target");

        String canonicalRequest = "POST\n" + canonicalUri + "\n\n"
                + canonicalHeaders + "\n"
                + signedHeaders + "\n"
                + payloadHash;

        String credentialScope = dateStamp + "/" + region + "/" + SERVICE + "/aws4_request";
        String stringToSign = ALGORITHM + "\n" + amzDate + "\n" + credentialScope + "\n"
                + sha256Hex(canonicalRequest);

        byte[] signingKey = deriveSigningKey(secretKey, dateStamp, region, SERVICE);
        String signature = HexFormat.of().formatHex(hmacSha256(signingKey, stringToSign));
        String authorization = ALGORITHM + " Credential=" + accessKey + "/" + credentialScope
                + ", SignedHeaders=" + signedHeaders + ", Signature=" + signature;

        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Content-Type", CONTENT_TYPE);
        headers.put("X-Amz-Date", amzDate);
        headers.put("X-Amz-Target", target);
        headers.put("Authorization", authorization);

        if (sessionToken != null && !sessionToken.isBlank()) {
            headers.put("X-Amz-Security-Token", sessionToken);
        }

        Duration effectiveTimeout = requestTimeout != null ? requestTimeout : timeout;
        HttpTransport.HttpResponseData response = httpTransport.execute(
                new HttpTransport.HttpRequestData("POST", endpoint.toString(), headers, jsonBody, effectiveTimeout)
        );

        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new QueueException("SQS HTTP " + response.statusCode() + " on " + target + ": " + response.body());
        }

        return response.body();

    }

    public static byte[] deriveSigningKey(String secretKey, String dateStamp, String region, String service) throws Exception {

        byte[] kDate = hmacSha256(("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), dateStamp);
        byte[] kRegion = hmacSha256(kDate, region);
        byte[] kService = hmacSha256(kRegion, service);
        return hmacSha256(kService, "aws4_request");

    }

    public static byte[] hmacSha256(byte[] key, String data) throws Exception {

        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));

    }

    public static String sha256Hex(String input) throws Exception {

        MessageDigest md = MessageDigest.getInstance("SHA-256");
        return HexFormat.of().formatHex(md.digest(input.getBytes(StandardCharsets.UTF_8)));

    }
}
