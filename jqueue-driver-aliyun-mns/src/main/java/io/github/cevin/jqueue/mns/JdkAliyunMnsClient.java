package io.github.cevin.jqueue.mns;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.http.HttpTransport;
import io.github.cevin.jqueue.core.http.JdkHttpTransport;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.StringReader;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Zero-SDK Aliyun MNS HTTP REST client using pluggable {@link HttpTransport}
 * (defaults to JDK 17 {@link JdkHttpTransport}) and native HMAC-SHA1 {@code MNS} authorization signing.
 */
public class JdkAliyunMnsClient implements AliyunMnsClient {

    public static final String MNS_API_VERSION = "2015-06-06";
    private static final String XML_NS = "http://mns.aliyuncs.com/doc/v1/";
    private static final String CONTENT_TYPE_XML = "text/xml;charset=utf-8";
    private static final DateTimeFormatter RFC_1123 =
            DateTimeFormatter.ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", Locale.US).withZone(ZoneOffset.UTC);

    private final String endpoint;
    private final String accessKeyId;
    private final String accessKeySecret;
    private final String securityToken;
    private final boolean base64Encode;
    private final Duration timeout;
    private final HttpTransport httpTransport;

    public JdkAliyunMnsClient(String endpoint, String accessKeyId, String accessKeySecret) {
        this(endpoint, accessKeyId, accessKeySecret, null, true, Duration.ofSeconds(30), null);
    }

    public JdkAliyunMnsClient(String endpoint,
                              String accessKeyId,
                              String accessKeySecret,
                              String securityToken,
                              boolean base64Encode,
                              Duration timeout,
                              HttpTransport httpTransport) {

        String normalized = Objects.requireNonNull(endpoint, "endpoint must not be null").trim();

        if (normalized.isBlank()) {
            throw new QueueException("Aliyun MNS endpoint must not be blank");
        }

        this.endpoint = normalized.endsWith("/") ? normalized.substring(0, normalized.length() - 1) : normalized;
        this.accessKeyId = requireNonBlank(accessKeyId, "accessKeyId");
        this.accessKeySecret = requireNonBlank(accessKeySecret, "accessKeySecret");
        this.securityToken = (securityToken == null || securityToken.isBlank()) ? null : securityToken.trim();
        this.base64Encode = base64Encode;
        this.timeout = (timeout == null || timeout.isNegative() || timeout.isZero())
                ? Duration.ofSeconds(30) : timeout;
        this.httpTransport = httpTransport != null ? httpTransport : new JdkHttpTransport(this.timeout);

    }

    private static String requireNonBlank(String value, String name) {

        if (value == null || value.isBlank()) {
            throw new QueueException("Aliyun MNS " + name + " must not be blank");
        }

        return value.trim();

    }

    public HttpTransport getHttpTransport() {
        return httpTransport;
    }

    @Override
    public String sendMessage(String queue, String body, int delaySeconds, int priority) {

        String encodedBody = base64Encode
                ? Base64.getEncoder().encodeToString(body.getBytes(StandardCharsets.UTF_8))
                : body;
        int safePriority = Math.min(16, Math.max(1, priority));
        String xml = "<Message xmlns=\"" + XML_NS + "\">"
                + "<MessageBody>" + escapeXml(encodedBody) + "</MessageBody>"
                + "<DelaySeconds>" + Math.max(0, delaySeconds) + "</DelaySeconds>"
                + "<Priority>" + safePriority + "</Priority>"
                + "</Message>";

        String resource = "/queues/" + encodeSegment(queue) + "/messages";
        HttpTransport.HttpResponseData response = execute("POST", resource, xml, CONTENT_TYPE_XML);
        ensureSuccess(response, resource);
        Document doc = parseXml(response.body());
        String msgId = textOf(doc, "MessageId");
        return (msgId == null || msgId.isBlank()) ? null : msgId;

    }

    @Override
    public ReceivedMessage receiveMessage(String queue, int waitSeconds) {

        String resource = "/queues/" + encodeSegment(queue) + "/messages";
        int clampedWait = Math.max(0, Math.min(30, waitSeconds));

        if (clampedWait > 0) {
            resource = resource + "?waitseconds=" + clampedWait;
        }

        Duration effectiveTimeout = clampedWait > 0
                ? Duration.ofSeconds(Math.max(timeout.toSeconds(), clampedWait + 5L))
                : timeout;
        HttpTransport.HttpResponseData response = execute("GET", resource, null, "", effectiveTimeout);

        if (response.statusCode() == 404 && response.body() != null && response.body().contains("MessageNotExist")) {
            return null;
        }

        ensureSuccess(response, resource);
        Document doc = parseXml(response.body());
        return parseMessageElement(doc.getDocumentElement());

    }

    @Override
    public List<ReceivedMessage> batchReceiveMessages(String queue, int waitSeconds, int maxMessages) {

        int clampedCount = Math.max(1, Math.min(MAX_RECEIVE_BATCH_SIZE, maxMessages));

        if (clampedCount <= 1) {
            ReceivedMessage single = receiveMessage(queue, waitSeconds);
            return single == null ? List.of() : List.of(single);
        }

        int clampedWait = Math.max(0, Math.min(30, waitSeconds));
        String resource = "/queues/" + encodeSegment(queue) + "/messages?numOfMessages=" + clampedCount;

        if (clampedWait > 0) {
            resource = resource + "&waitseconds=" + clampedWait;
        }

        Duration effectiveTimeout = clampedWait > 0
                ? Duration.ofSeconds(Math.max(timeout.toSeconds(), clampedWait + 5L))
                : timeout;
        HttpTransport.HttpResponseData response = execute("GET", resource, null, "", effectiveTimeout);

        if (response.statusCode() == 404 && response.body() != null && response.body().contains("MessageNotExist")) {
            return List.of();
        }

        ensureSuccess(response, resource);
        Document doc = parseXml(response.body());
        NodeList nodes = doc.getElementsByTagName("Message");

        if (nodes.getLength() == 0) {
            return List.of();
        }

        List<ReceivedMessage> messages = new ArrayList<>(nodes.getLength());

        for (int i = 0; i < nodes.getLength(); i++) {
            Node node = nodes.item(i);

            if (node instanceof Element element) {
                ReceivedMessage parsed = parseMessageElement(element);

                if (parsed != null) {
                    messages.add(parsed);
                }
            }
        }

        return messages;

    }

    private ReceivedMessage parseMessageElement(Element element) {

        if (element == null) {
            return null;
        }

        String receiptHandle = childText(element, "ReceiptHandle");

        if (receiptHandle == null || receiptHandle.isBlank()) {
            return null;
        }

        String rawBody = childText(element, "MessageBody");
        String body = rawBody == null ? "" : (base64Encode
                ? new String(Base64.getDecoder().decode(rawBody.trim()), StandardCharsets.UTF_8)
                : rawBody);
        String dequeueStr = childText(element, "DequeueCount");
        int dequeueCount = 1;

        if (dequeueStr != null && !dequeueStr.isBlank()) {
            try {
                dequeueCount = Math.max(1, Integer.parseInt(dequeueStr.trim()));
            } catch (NumberFormatException ex) {
                dequeueCount = 1;
            }
        }

        return new ReceivedMessage(childText(element, "MessageId"), receiptHandle, body, dequeueCount);

    }

    private static String childText(Element parent, String tagName) {

        NodeList children = parent.getChildNodes();

        for (int i = 0; i < children.getLength(); i++) {
            Node child = children.item(i);

            if (child.getNodeType() == Node.ELEMENT_NODE && tagName.equals(child.getNodeName())) {
                return child.getTextContent();
            }
        }

        return null;

    }

    @Override
    public void deleteMessage(String queue, String receiptHandle) {

        String resource = "/queues/" + encodeSegment(queue) + "/messages?ReceiptHandle=" + encodeQuery(receiptHandle);
        HttpTransport.HttpResponseData response = execute("DELETE", resource, null, "");
        ensureSuccess(response, resource);

    }

    @Override
    public void changeMessageVisibility(String queue, String receiptHandle, int visibilityTimeoutSeconds) {

        int safeVisibility = Math.min(MAX_VISIBILITY_TIMEOUT_SECONDS, Math.max(1, visibilityTimeoutSeconds));
        String resource = "/queues/" + encodeSegment(queue)
                + "/messages?ReceiptHandle=" + encodeQuery(receiptHandle)
                + "&VisibilityTimeout=" + safeVisibility;
        HttpTransport.HttpResponseData response = execute("PUT", resource, null, "");
        ensureSuccess(response, resource);

    }

    @Override
    public long getQueueSize(String queue) {

        String resource = "/queues/" + encodeSegment(queue);
        HttpTransport.HttpResponseData response = execute("GET", resource, null, "");
        ensureSuccess(response, resource);
        Document doc = parseXml(response.body());
        return parseLong(textOf(doc, "ActiveMessages"))
                + parseLong(textOf(doc, "InactiveMessages"))
                + parseLong(textOf(doc, "DelayMessages"));

    }

    protected HttpTransport.HttpResponseData execute(String method,
                                                     String canonicalResource,
                                                     String body,
                                                     String contentType) {
        return execute(method, canonicalResource, body, contentType, timeout);
    }

    protected HttpTransport.HttpResponseData execute(String method,
                                                     String canonicalResource,
                                                     String body,
                                                     String contentType,
                                                     Duration requestTimeout) {

        String date = RFC_1123.format(ZonedDateTime.now(ZoneOffset.UTC));
        Map<String, String> mnsHeaders = new TreeMap<>();
        mnsHeaders.put("x-mns-version", MNS_API_VERSION);

        if (securityToken != null) {
            mnsHeaders.put("x-mns-security-token", securityToken);
        }

        String signature = sign(method, "", contentType, date, mnsHeaders, canonicalResource);
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Date", date);
        headers.put("Authorization", "MNS " + accessKeyId + ":" + signature);

        if (contentType != null && !contentType.isBlank()) {
            headers.put("Content-Type", contentType);
        }

        headers.putAll(mnsHeaders);
        Duration effectiveTimeout = requestTimeout != null ? requestTimeout : timeout;

        try {
            return httpTransport.execute(new HttpTransport.HttpRequestData(
                    method, endpoint + canonicalResource, headers, body, effectiveTimeout
            ));

        } catch (QueueException e) {
            throw e;
        } catch (Exception e) {
            throw new QueueException("Aliyun MNS request failed: " + method + " " + canonicalResource, e);
        }

    }

    protected String sign(String method,
                          String contentMd5,
                          String contentType,
                          String date,
                          Map<String, String> mnsHeaders,
                          String canonicalResource) {

        StringBuilder canonicalHeaders = new StringBuilder();

        for (Map.Entry<String, String> entry : new TreeMap<>(mnsHeaders).entrySet()) {
            canonicalHeaders.append(entry.getKey().toLowerCase(Locale.ROOT))
                    .append(':')
                    .append(entry.getValue().trim())
                    .append('\n');
        }

        String stringToSign = method.toUpperCase(Locale.ROOT) + "\n"
                + (contentMd5 == null ? "" : contentMd5) + "\n"
                + (contentType == null ? "" : contentType) + "\n"
                + date + "\n"
                + canonicalHeaders
                + canonicalResource;

        try {

            Mac mac = Mac.getInstance("HmacSHA1");
            mac.init(new SecretKeySpec(accessKeySecret.getBytes(StandardCharsets.UTF_8), "HmacSHA1"));
            return Base64.getEncoder().encodeToString(mac.doFinal(stringToSign.getBytes(StandardCharsets.UTF_8)));

        } catch (Exception e) {
            throw new QueueException("Failed to sign Aliyun MNS request", e);
        }

    }

    private void ensureSuccess(HttpTransport.HttpResponseData response, String resource) {

        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new QueueException("Aliyun MNS HTTP " + response.statusCode()
                    + " for " + resource + ": " + response.body());
        }

    }

    private Document parseXml(String xml) {

        if (xml == null || xml.isBlank()) {
            throw new QueueException("Empty XML response from Aliyun MNS");
        }

        try {

            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(false);
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
            factory.setXIncludeAware(false);
            factory.setExpandEntityReferences(false);
            return factory.newDocumentBuilder().parse(new InputSource(new StringReader(xml)));

        } catch (Exception e) {
            throw new QueueException("Failed to parse Aliyun MNS XML response", e);
        }

    }

    private static String textOf(Document doc, String tagName) {

        NodeList nodes = doc.getElementsByTagName(tagName);
        return nodes.getLength() > 0 ? nodes.item(0).getTextContent() : null;

    }

    private static long parseLong(String value) {

        if (value == null || value.isBlank()) {
            return 0L;
        }

        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException ex) {
            return 0L;
        }

    }

    private static String encodeSegment(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String encodeQuery(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private static String escapeXml(String input) {

        return input.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&apos;");

    }
}
