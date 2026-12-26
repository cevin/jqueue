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
}
