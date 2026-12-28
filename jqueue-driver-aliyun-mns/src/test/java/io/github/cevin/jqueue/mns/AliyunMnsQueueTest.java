package io.github.cevin.jqueue.mns;

import com.sun.net.httpserver.HttpServer;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AliyunMnsQueueTest {

    @Test
    void aliyunMnsDriverWorksEndToEndOverHttp() throws IOException {
        AtomicReference<String> lastMethod = new AtomicReference<>();
        AtomicReference<String> lastUri = new AtomicReference<>();
        AtomicReference<String> lastAuth = new AtomicReference<>();
        AtomicReference<String> lastVersion = new AtomicReference<>();
        AtomicReference<String> lastToken = new AtomicReference<>();
        AtomicReference<String> lastBody = new AtomicReference<>();
        AtomicInteger receiveCalls = new AtomicInteger();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();

        server.createContext("/", exchange -> {
            String method = exchange.getRequestMethod();
            String uri = exchange.getRequestURI().toString();
            lastMethod.set(method);
            lastUri.set(uri);
            lastAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            lastVersion.set(exchange.getRequestHeaders().getFirst("x-mns-version"));
            lastToken.set(exchange.getRequestHeaders().getFirst("x-mns-security-token"));
            String reqBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            lastBody.set(reqBody);

            int status = 200;
            String resp = "";

            if ("POST".equals(method) && uri.endsWith("/messages")) {
                status = 201;
                resp = "<Message xmlns=\"http://mns.aliyuncs.com/doc/v1/\"><MessageId>mns-msg-1</MessageId></Message>";
            } else if ("GET".equals(method) && uri.contains("/messages")) {
                if (receiveCalls.incrementAndGet() == 2) {
                    status = 404;
                    resp = "<Error><Code>MessageNotExist</Code><Message>Message not exist.</Message></Error>";
                } else {
                    String jobJson = "{\"id\":\"m1\",\"handler\":\"email\",\"data\":\"hi\",\"queue\":\"emails\",\"maxTries\":3}";
                    String encoded = Base64.getEncoder().encodeToString(jobJson.getBytes(StandardCharsets.UTF_8));
                    resp = "<Message><MessageId>mns-msg-1</MessageId><ReceiptHandle>rh+1/a=</ReceiptHandle>"
                            + "<MessageBody>" + encoded + "</MessageBody><DequeueCount>2</DequeueCount></Message>";
                }
            } else if ("DELETE".equals(method)) {
                status = 204;
            } else if ("PUT".equals(method)) {
                status = 200;
                resp = "<ChangeVisibility><ReceiptHandle>rh-next</ReceiptHandle></ChangeVisibility>";
            } else if ("GET".equals(method)) {
                resp = "<Queue><ActiveMessages>3</ActiveMessages><InactiveMessages>2</InactiveMessages>"
                        + "<DelayMessages>4</DelayMessages></Queue>";
            }

            byte[] out = resp.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/xml;charset=utf-8");
            exchange.sendResponseHeaders(status, status == 204 ? -1 : out.length);
            if (status != 204) {
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(out);
                }
            }
        });
        server.start();

        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new AliyunMnsQueueServiceProvider());
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("mns", "aliyun-mns")
                    .defaultQueue("emails")
                    .option("endpoint", baseUrl)
                    .option("accessKeyId", "ak-test")
                    .option("accessKeySecret", "sk-secret")
                    .option("securityToken", "sts-tok")
                    .option("waitSeconds", 10)
                    .option("priority", 4)
                    .build());

            Queue queue = manager.connection("mns");
            JobPayload payload = JobPayload.builder().id("m1").handler("email").data("hi").build();

            assertEquals("mns-msg-1", queue.later("emails", Duration.ofSeconds(25), payload).jobId());
            assertTrue(lastAuth.get().startsWith("MNS ak-test:"));
            assertEquals(JdkAliyunMnsClient.MNS_API_VERSION, lastVersion.get());
            assertEquals("sts-tok", lastToken.get());
            assertTrue(lastBody.get().contains("<DelaySeconds>25</DelaySeconds>"));
            assertTrue(lastBody.get().contains("<Priority>4</Priority>"));

            Job job = queue.pop("emails");
            assertNotNull(job);
            assertEquals("/queues/emails/messages?waitseconds=10", lastUri.get());
            assertEquals("mns-msg-1", job.getJobId());
            assertEquals(2, job.attempts());

            // Second pop receives 404 MessageNotExist -> returns null
            assertNull(queue.pop("emails"));

            // Release uses ChangeMessageVisibility with URL-encoded ReceiptHandle
            job.release(Duration.ofMillis(200));
            assertEquals("PUT", lastMethod.get());
            assertTrue(lastUri.get().contains("ReceiptHandle=rh%2B1%2Fa%3D"));
            assertTrue(lastUri.get().contains("VisibilityTimeout=1"));

            // Release >12h clamps to 43200s on a fresh pulled job
            Job job2 = queue.pop("emails");
            assertNotNull(job2);
            job2.release(Duration.ofHours(24));
            assertTrue(lastUri.get().contains("VisibilityTimeout=43200"));

            // Delete on a fresh pulled job
            Job job3 = queue.pop("emails");
            assertNotNull(job3);
            job3.delete();
            assertEquals("DELETE", lastMethod.get());
            assertTrue(lastUri.get().contains("ReceiptHandle=rh%2B1%2Fa%3D"));

            assertEquals(9L, queue.size("emails"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void validateConfigurationsRejectsMissingOptionsAndSharedClientIsNotClosed() {
        AliyunMnsClient sharedClient = mock(AliyunMnsClient.class);

        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new AliyunMnsQueueServiceProvider());
            manager.boot();

            manager.addConnectionConfig(QueueConnectionConfig.builder("mns-missing", "aliyun-mns").build());
            assertThrows(QueueException.class, () -> manager.validateConfigurations());

            manager.addConnectionConfig(QueueConnectionConfig.builder("mns-missing", "aliyun-mns")
                    .option("client", "wrong-type")
                    .build());
            assertThrows(QueueException.class, () -> manager.validateConfigurations());

            manager.addConnectionConfig(QueueConnectionConfig.builder("mns-missing", "aliyun-mns")
                    .option("client", sharedClient)
                    .build());
            assertDoesNotThrow(() -> manager.validateConfigurations());
            manager.connection("mns-missing").close();
        }

        verify(sharedClient, never()).close();
    }

    @Test
    void receiveMessageAddsTimeoutBufferAboveLongPollWaitSeconds() {
        AtomicReference<Duration> capturedTimeout = new AtomicReference<>();
        io.github.cevin.jqueue.core.http.HttpTransport transport = request -> {
            capturedTimeout.set(request.timeout());
            return new io.github.cevin.jqueue.core.http.HttpTransport.HttpResponseData(
                    404, "<Error><Code>MessageNotExist</Code></Error>"
            );
        };

        JdkAliyunMnsClient client = new JdkAliyunMnsClient(
                "http://127.0.0.1:18080", "ak", "sk", null, true, Duration.ofSeconds(10), transport
        );
        assertNull(client.receiveMessage("emails", 30));
        assertEquals(Duration.ofSeconds(35), capturedTimeout.get());
    }

    @Test
    void aliyunMnsPullBatchSizeBuffersMessagesAndClampsTo16() {
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<String> lastUrl = new AtomicReference<>();
        AtomicReference<Duration> capturedTimeout = new AtomicReference<>();
        io.github.cevin.jqueue.core.http.HttpTransport transport = req -> {
            lastUrl.set(req.url());
            capturedTimeout.set(req.timeout());
            int call = calls.incrementAndGet();

            if (call == 1) {
                String j1 = Base64.getEncoder().encodeToString(
                        "{\"id\":\"m1\",\"handler\":\"h\",\"data\":\"1\",\"queue\":\"emails\",\"maxTries\":3}".getBytes(StandardCharsets.UTF_8));
                String j2 = Base64.getEncoder().encodeToString(
                        "{\"id\":\"m2\",\"handler\":\"h\",\"data\":\"2\",\"queue\":\"emails\",\"maxTries\":3}".getBytes(StandardCharsets.UTF_8));
                String xml = "<Messages xmlns=\"http://mns.aliyuncs.com/doc/v1/\">"
                        + "<Message><MessageId>id-1</MessageId><ReceiptHandle>rh-1</ReceiptHandle><MessageBody>" + j1 + "</MessageBody><DequeueCount>1</DequeueCount></Message>"
                        + "<Message><MessageId>id-2</MessageId><ReceiptHandle>rh-2</ReceiptHandle><MessageBody>" + j2 + "</MessageBody><DequeueCount>3</DequeueCount></Message>"
                        + "</Messages>";
                return new io.github.cevin.jqueue.core.http.HttpTransport.HttpResponseData(200, xml);
            }

            return new io.github.cevin.jqueue.core.http.HttpTransport.HttpResponseData(
                    404, "<Error><Code>MessageNotExist</Code></Error>"
            );
        };

        try (QueueManager manager = new QueueManager()) {
            manager.setHttpTransport(transport);
            manager.registerProvider(new AliyunMnsQueueServiceProvider());
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("mns-batch", "aliyun-mns")
                    .defaultQueue("emails")
                    .option("endpoint", "http://127.0.0.1:18080")
                    .option("accessKeyId", "ak")
                    .option("accessKeySecret", "sk")
                    .option("waitSeconds", 15)
                    .option("timeoutSeconds", 10)
                    .option("pullBatchSize", 50)
                    .build());

            Queue queue = manager.connection("mns-batch");
            assertEquals(16, queue.unwrap(AliyunMnsQueue.class).getPullBatchSize());

            Job j1 = queue.pop("emails");
            Job j2 = queue.pop("emails");
            assertNotNull(j1);
            assertNotNull(j2);
            assertEquals(1, calls.get());
            assertTrue(lastUrl.get().endsWith("/queues/emails/messages?numOfMessages=16&waitseconds=15"));
            assertEquals(Duration.ofSeconds(20), capturedTimeout.get());
            assertEquals("id-1", j1.getJobId());
            assertEquals(1, j1.attempts());
            assertEquals("id-2", j2.getJobId());
            assertEquals(3, j2.attempts());

            // Buffer drained -> triggers second batch HTTP call
            assertNull(queue.pop("emails"));
            assertEquals(2, calls.get());
        }
    }
}
