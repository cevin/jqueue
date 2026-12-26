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
                resp = "{\"success\":true,\"result\":{\"messages\":[{\"id\":\"cf-1\",\"lease_id\":\"lease-99\",\"body\":\""
                        + escaped + "\",\"attempts\":2,\"timestamp_ms\":1700000000000}]}}";
            } else if (path.endsWith("/messages")) {
                resp = "{\"success\":true,\"result\":{\"message_id\":\"cf-msg-1\"}}";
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

            assertEquals("cf-msg-1", queue.later("emails", Duration.ofSeconds(15), payload).jobId());
            assertEquals("Bearer tok-secret", authHeader.get());
            assertTrue(lastBody.get().contains("\"delay_seconds\":15"));

            queue.bulk("emails", List.of(payload));
            assertTrue(paths.contains("/client/v4/accounts/acc-123/queues/qid-emails/messages/batch"));

            Job job = queue.pop("emails");
            assertNotNull(job);
            assertEquals("cf-1", job.getJobId());
            assertEquals(2, job.attempts());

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
}
