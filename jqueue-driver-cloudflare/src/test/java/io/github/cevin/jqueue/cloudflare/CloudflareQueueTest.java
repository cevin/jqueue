package io.github.cevin.jqueue.cloudflare;

import com.sun.net.httpserver.HttpServer;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.QueueManager;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class CloudflareQueueTest {

    @Test
    void cloudflareDriverWorksEndToEndOverHttp() throws IOException {
        List<String> paths = new ArrayList<>();
        AtomicReference<String> authHeader = new AtomicReference<>();
        AtomicReference<String> lastBody = new AtomicReference<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        String baseUrl = "http://127.0.0.1:" + port;

        server.createContext("/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            paths.add(path);
            authHeader.set(exchange.getRequestHeaders().getFirst("Authorization"));
            String reqBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            lastBody.set(reqBody);

            String resp;
            if (path.endsWith("/messages/pull")) {
                String jobJson = "{\"id\":\"cf-1\",\"handler\":\"email\",\"data\":\"hi\",\"queue\":\"emails\",\"maxTries\":3}";
                String escaped = jobJson.replace("\"", "\\\"");
                // Cloudflare Queues returns 0-based attempts (1 = second delivery)
                resp = "{\"success\":true,\"result\":{\"message_backlog_count\":5,\"messages\":[{\"id\":\"cf-1\",\"lease_id\":\"lease-99\",\"body\":\""
                        + escaped + "\",\"attempts\":1,\"timestamp_ms\":1700000000000}]}}";
            } else if (path.endsWith("/messages")) {
                resp = "{\"success\":true,\"result\":{\"metadata\":{\"metrics\":{\"backlog_count\":7,\"backlog_bytes\":1024}}}}";
            } else {
                resp = "{\"success\":true,\"result\":{}}";
            }
            byte[] out = resp.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, out.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(out);
            }
        });
        server.start();

        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new CloudflareQueueServiceProvider());
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("cf", "cloudflare")
                    .defaultQueue("emails")
                    .option("endpoint", baseUrl)
                    .option("accountId", "acc-123")
                    .option("apiToken", "tok-secret")
                    .option("queueId", "qid-emails")
                    .build());

            Queue queue = manager.connection("cf");
            JobPayload payload = JobPayload.builder().id("cf-1").handler("email").data("hi").build();

            assertEquals("cf-1", queue.later("emails", Duration.ofSeconds(15), payload).jobId());
            assertEquals("Bearer tok-secret", authHeader.get());
            assertTrue(lastBody.get().contains("\"delay_seconds\":15"));
            assertTrue(lastBody.get().contains("\"content_type\":\"text\""));
            assertEquals(7L, queue.size("emails"));

            queue.bulk("emails", List.of(payload));
            assertTrue(paths.contains("/client/v4/accounts/acc-123/queues/qid-emails/messages/batch"));
            assertTrue(lastBody.get().contains("\"content_type\":\"text\""));

            Job job = queue.pop("emails");
            assertNotNull(job);
            assertEquals("cf-1", job.getJobId());
            assertEquals(2, job.attempts());
            assertEquals(5L, queue.size("emails"));

            job.delete();
            assertTrue(lastBody.get().contains("lease-99"));
            assertTrue(lastBody.get().contains("acks"));

            // Release on a fresh pulled job sends retries
            Job job2 = queue.pop("emails");
            job2.release(Duration.ofSeconds(5));
            assertTrue(lastBody.get().contains("retries"));
            assertTrue(lastBody.get().contains("\"delay_seconds\":5"));

            // Sub-second release rounds up to 1s; >12h release clamps to 43200s
            Job job3 = queue.pop("emails");
            job3.release(Duration.ofMillis(250));
            assertTrue(lastBody.get().contains("\"delay_seconds\":1"));

            Job job4 = queue.pop("emails");
            job4.release(Duration.ofHours(24));
            assertTrue(lastBody.get().contains("\"delay_seconds\":43200"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void cloudflareSupportsGlobalApiKeyJsonContentTypeAndValidatesConfig() {
        AtomicReference<io.github.cevin.jqueue.core.http.HttpTransport.HttpRequestData> captured = new AtomicReference<>();
        io.github.cevin.jqueue.core.http.HttpTransport mockTransport = req -> {
            captured.set(req);
            return new io.github.cevin.jqueue.core.http.HttpTransport.HttpResponseData(
                    200, "{\"success\":true,\"result\":{\"metadata\":{\"metrics\":{\"backlog_count\":3}}}}"
            );
        };

        try (QueueManager manager = new QueueManager()) {
            manager.setHttpTransport(mockTransport);
            manager.registerProvider(new CloudflareQueueServiceProvider());
            manager.boot();

            // Missing auth fails validateConfigurations
            manager.addConnectionConfig(QueueConnectionConfig.builder("cf-bad", "cloudflare")
                    .option("accountId", "acc-1")
                    .build());
            assertThrows(io.github.cevin.jqueue.core.QueueException.class, () -> manager.validateConfigurations());

            // Invalid contentType fails validateConfigurations
            manager.addConnectionConfig(QueueConnectionConfig.builder("cf-bad", "cloudflare")
                    .option("accountId", "acc-1")
                    .option("apiToken", "tok")
                    .option("contentType", "xml")
                    .build());
            assertThrows(io.github.cevin.jqueue.core.QueueException.class, () -> manager.validateConfigurations());

            // Global API key + contentType="json"
            manager.addConnectionConfig(QueueConnectionConfig.builder("cf-bad", "cloudflare")
                    .defaultQueue("events")
                    .option("accountId", "acc-1")
                    .option("authEmail", "dev@example.com")
                    .option("authKey", "global-key-123")
                    .option("contentType", "json")
                    .option("queueId", "qid-1")
                    .build());
            assertDoesNotThrow(() -> manager.validateConfigurations());

            Queue queue = manager.connection("cf-bad");
            JobPayload payload = JobPayload.builder().id("j-json").handler("h").data("v").build();
            assertEquals("j-json", queue.push("events", payload).jobId());

            var req = captured.get();
            assertNull(req.headers().get("Authorization"));
            assertEquals("dev@example.com", req.headers().get("X-Auth-Email"));
            assertEquals("global-key-123", req.headers().get("X-Auth-Key"));
            assertTrue(req.body().contains("\"content_type\":\"json\""));
            assertTrue(req.body().contains("\"body\":{\"id\":\"j-json\""));
            assertEquals(3L, queue.size("events"));
        }
    }

    @Test
    void cloudflarePullBatchSizeBuffersMessagesAndClampsTo100() {
        java.util.concurrent.atomic.AtomicInteger pullCalls = new java.util.concurrent.atomic.AtomicInteger();
        AtomicReference<String> lastPullBody = new AtomicReference<>();
        io.github.cevin.jqueue.core.http.HttpTransport mockTransport = req -> {
            if (req.url().endsWith("/messages/pull")) {
                lastPullBody.set(req.body());
                int call = pullCalls.incrementAndGet();

                if (call == 1) {
                    String j1 = "{\\\"id\\\":\\\"b1\\\",\\\"handler\\\":\\\"h\\\",\\\"data\\\":\\\"d1\\\",\\\"queue\\\":\\\"events\\\",\\\"maxTries\\\":3}";
                    String j2 = "{\\\"id\\\":\\\"b2\\\",\\\"handler\\\":\\\"h\\\",\\\"data\\\":\\\"d2\\\",\\\"queue\\\":\\\"events\\\",\\\"maxTries\\\":3}";
                    String body = "{\"success\":true,\"result\":{\"message_backlog_count\":2,\"messages\":["
                            + "{\"id\":\"b1\",\"lease_id\":\"l1\",\"body\":\"" + j1 + "\",\"attempts\":0,\"timestamp_ms\":1},"
                            + "{\"id\":\"b2\",\"lease_id\":\"l2\",\"body\":\"" + j2 + "\",\"attempts\":2,\"timestamp_ms\":2}"
                            + "]}}";
                    return new io.github.cevin.jqueue.core.http.HttpTransport.HttpResponseData(200, body);
                }

                return new io.github.cevin.jqueue.core.http.HttpTransport.HttpResponseData(
                        200, "{\"success\":true,\"result\":{\"message_backlog_count\":0,\"messages\":[]}}"
                );
            }

            return new io.github.cevin.jqueue.core.http.HttpTransport.HttpResponseData(200, "{\"success\":true,\"result\":{}}");
        };

        try (QueueManager manager = new QueueManager()) {
            manager.setHttpTransport(mockTransport);
            manager.registerProvider(new CloudflareQueueServiceProvider());
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("cf-batch", "cloudflare")
                    .defaultQueue("events")
                    .option("accountId", "acc-1")
                    .option("apiToken", "tok")
                    .option("queueId", "qid-1")
                    .option("pullBatchSize", 250)
                    .build());

            Queue queue = manager.connection("cf-batch");
            assertEquals(100, queue.unwrap(CloudflareQueue.class).getPullBatchSize());

            Job first = queue.pop("events");
            Job second = queue.pop("events");
            assertNotNull(first);
            assertNotNull(second);
            assertEquals(1, pullCalls.get());
            assertTrue(lastPullBody.get().contains("\"batch_size\":100"));
            assertEquals("b1", first.getJobId());
            assertEquals(1, first.attempts());
            assertEquals("b2", second.getJobId());
            assertEquals(3, second.attempts());

            // Buffer drained -> triggers second pull
            assertNull(queue.pop("events"));
            assertEquals(2, pullCalls.get());
        }
    }
}
