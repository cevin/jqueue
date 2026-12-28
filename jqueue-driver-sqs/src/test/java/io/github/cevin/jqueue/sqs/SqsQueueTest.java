package io.github.cevin.jqueue.sqs;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.QueueManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;

import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SqsQueueTest {

    @Mock
    private SqsClient sqsClient;

    @Test
    void sendsReceivesDeletesReleasesAndCountsSqsMessages() {
        when(sqsClient.sendMessage(any(SendMessageRequest.class)))
                .thenReturn(SendMessageResponse.builder().messageId("SQS-1").build());

        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new SqsQueueServiceProvider(sqsClient));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("sqs", "sqs")
                    .option("prefix", "https://sqs.us-east-1.amazonaws.com/123456789012")
                    .build());

            Queue queue = manager.connection("sqs");
            JobPayload payload = JobPayload.builder().id("q1").handler("notify").data("hi").build();
            String raw = manager.getSerializer().serializePayload(payload);

            // Delay > 900s should be capped at 900s per SQS limit
            assertEquals("SQS-1", queue.later("jobs", Duration.ofSeconds(1200), payload).jobId());
            ArgumentCaptor<SendMessageRequest> sendCaptor = ArgumentCaptor.forClass(SendMessageRequest.class);
            verify(sqsClient).sendMessage(sendCaptor.capture());
            assertEquals("https://sqs.us-east-1.amazonaws.com/123456789012/jobs", sendCaptor.getValue().queueUrl());
            assertEquals(900, sendCaptor.getValue().delaySeconds());

            Message sqsMsg = Message.builder()
                    .messageId("SQS-1")
                    .receiptHandle("rh-1")
                    .body(raw)
                    .attributes(Map.of(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT, "3"))
                    .build();
            when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
                    .thenReturn(ReceiveMessageResponse.builder().messages(sqsMsg).build());

            Job job = queue.pop("jobs");
            assertNotNull(job);
            assertEquals(3, job.attempts());

            job.release(Duration.ofSeconds(10));
            verify(sqsClient).changeMessageVisibility(any(ChangeMessageVisibilityRequest.class));

            job.delete();
            verify(sqsClient).deleteMessage(any(DeleteMessageRequest.class));

            when(sqsClient.getQueueAttributes(any(GetQueueAttributesRequest.class)))
                    .thenReturn(GetQueueAttributesResponse.builder().attributes(Map.of(
                            QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES, "2",
                            QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_DELAYED, "1",
                            QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_NOT_VISIBLE, "3"
                    )).build());
            assertEquals(6L, queue.size("jobs"));
        }
    }

    @Test
    void simpleSqsHttpClientSignsWithSigV4AndWorksOverHttpWithoutAwsSdk() throws Exception {
        java.util.List<String> targets = new java.util.ArrayList<>();
        java.util.concurrent.atomic.AtomicReference<String> auth = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<String> lastReq = new java.util.concurrent.atomic.AtomicReference<>();

        com.sun.net.httpserver.HttpServer server = com.sun.net.httpserver.HttpServer.create(
                new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/";

        server.createContext("/", exchange -> {
            String target = exchange.getRequestHeaders().getFirst("X-Amz-Target");
            targets.add(target);
            auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            lastReq.set(new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));

            String resp = switch (target) {
                case "AmazonSQS.SendMessage" -> "{\"MessageId\":\"http-msg-1\"}";
                case "AmazonSQS.ReceiveMessage" -> {
                    String jobJson = "{\"id\":\"s1\",\"handler\":\"demo\",\"data\":\"ok\",\"queue\":\"q\",\"maxTries\":3}";
                    String escaped = jobJson.replace("\"", "\\\"");
                    yield "{\"Messages\":[{\"MessageId\":\"http-msg-1\",\"ReceiptHandle\":\"rh-9\",\"Body\":\""
                            + escaped + "\",\"Attributes\":{\"ApproximateReceiveCount\":\"2\"}}]}";
                }
                case "AmazonSQS.GetQueueAttributes" ->
                        "{\"Attributes\":{\"ApproximateNumberOfMessages\":\"4\",\"ApproximateNumberOfMessagesDelayed\":\"1\",\"ApproximateNumberOfMessagesNotVisible\":\"2\"}}";
                default -> "{}";
            };
            byte[] out = resp.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/x-amz-json-1.0");
            exchange.sendResponseHeaders(200, out.length);
            try (var os = exchange.getResponseBody()) {
                os.write(out);
            }
        });
        server.start();

        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new SqsQueueServiceProvider());
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("sqs-http", "sqs")
                    .option("accessKey", "AKIA_TEST")
                    .option("secretKey", "SECRET_TEST")
                    .option("region", "us-east-1")
                    .option("endpoint", endpoint)
                    .option("prefix", "http://127.0.0.1/000000000000")
                    .build());

            Queue queue = manager.connection("sqs-http");
            assertInstanceOf(SimpleSqsHttpClient.class, queue.unwrap(SqsQueue.class).getSqsOperations());

            JobPayload payload = JobPayload.builder().id("s1").handler("demo").data("ok").build();
            assertEquals("http-msg-1", queue.later("q", Duration.ofSeconds(12), payload).jobId());
            assertTrue(auth.get().startsWith("AWS4-HMAC-SHA256 Credential=AKIA_TEST/"));
            assertTrue(lastReq.get().contains("\"DelaySeconds\":12"));

            Job job = queue.pop("q");
            assertNotNull(job);
            assertEquals(2, job.attempts());
            job.delete();

            assertEquals(7L, queue.size("q"));
            assertTrue(targets.contains("AmazonSQS.DeleteMessage"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sqsPullBatchSizeBuffersMessagesAndClampsTo10ForSdkAdapter() {
        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new SqsQueueServiceProvider(sqsClient));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("sqs-batch", "sqs")
                    .option("prefix", "https://sqs.us-east-1.amazonaws.com/123456789012")
                    .option("pullBatchSize", 50)
                    .build());

            Queue queue = manager.connection("sqs-batch");
            assertEquals(10, queue.unwrap(SqsQueue.class).getPullBatchSize());

            String raw1 = manager.getSerializer().serializePayload(JobPayload.builder().id("s1").handler("h").data("1").build());
            String raw2 = manager.getSerializer().serializePayload(JobPayload.builder().id("s2").handler("h").data("2").build());
            Message m1 = Message.builder().messageId("m1").receiptHandle("r1").body(raw1)
                    .attributes(Map.of(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT, "1")).build();
            Message m2 = Message.builder().messageId("m2").receiptHandle("r2").body(raw2)
                    .attributes(Map.of(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT, "4")).build();

            when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
                    .thenReturn(ReceiveMessageResponse.builder().messages(m1, m2).build())
                    .thenReturn(ReceiveMessageResponse.builder().build());

            Job j1 = queue.pop("jobs");
            Job j2 = queue.pop("jobs");
            assertNotNull(j1);
            assertNotNull(j2);
            assertEquals("m1", j1.getJobId());
            assertEquals(1, j1.attempts());
            assertEquals("m2", j2.getJobId());
            assertEquals(4, j2.attempts());

            // Buffer drained -> triggers second receiveMessage
            assertNull(queue.pop("jobs"));
            ArgumentCaptor<ReceiveMessageRequest> captor = ArgumentCaptor.forClass(ReceiveMessageRequest.class);
            verify(sqsClient, times(2)).receiveMessage(captor.capture());
            assertEquals(10, captor.getValue().maxNumberOfMessages());
        }
    }

    @Test
    void simpleSqsHttpClientReceiveBatchBuffersMultipleMessages() {
        java.util.concurrent.atomic.AtomicInteger receiveCalls = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicReference<String> lastBody = new java.util.concurrent.atomic.AtomicReference<>();
        io.github.cevin.jqueue.core.http.HttpTransport transport = req -> {
            lastBody.set(req.body());
            int call = receiveCalls.incrementAndGet();

            if (call == 1) {
                String j1 = "{\\\"id\\\":\\\"h1\\\",\\\"handler\\\":\\\"demo\\\",\\\"data\\\":\\\"1\\\",\\\"queue\\\":\\\"q\\\",\\\"maxTries\\\":3}";
                String j2 = "{\\\"id\\\":\\\"h2\\\",\\\"handler\\\":\\\"demo\\\",\\\"data\\\":\\\"2\\\",\\\"queue\\\":\\\"q\\\",\\\"maxTries\\\":3}";
                String resp = "{\"Messages\":["
                        + "{\"MessageId\":\"hm1\",\"ReceiptHandle\":\"rh1\",\"Body\":\"" + j1 + "\",\"Attributes\":{\"ApproximateReceiveCount\":\"1\"}},"
                        + "{\"MessageId\":\"hm2\",\"ReceiptHandle\":\"rh2\",\"Body\":\"" + j2 + "\",\"Attributes\":{\"ApproximateReceiveCount\":\"2\"}}"
                        + "]}";
                return new io.github.cevin.jqueue.core.http.HttpTransport.HttpResponseData(200, resp);
            }

            return new io.github.cevin.jqueue.core.http.HttpTransport.HttpResponseData(200, "{}");
        };

        try (QueueManager manager = new QueueManager()) {
            manager.setHttpTransport(transport);
            manager.registerProvider(new SqsQueueServiceProvider());
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("sqs-http-batch", "sqs")
                    .option("accessKey", "AK")
                    .option("secretKey", "SK")
                    .option("region", "us-east-1")
                    .option("prefix", "http://127.0.0.1/000")
                    .option("pullBatchSize", 5)
                    .build());

            Queue queue = manager.connection("sqs-http-batch");
            Job j1 = queue.pop("q");
            Job j2 = queue.pop("q");
            assertNotNull(j1);
            assertNotNull(j2);
            assertEquals(1, receiveCalls.get());
            assertTrue(lastBody.get().contains("\"MaxNumberOfMessages\":5"));
            assertEquals("hm1", j1.getJobId());
            assertEquals("hm2", j2.getJobId());
            assertEquals(2, j2.attempts());

            assertNull(queue.pop("q"));
            assertEquals(2, receiveCalls.get());
        }
    }
}
