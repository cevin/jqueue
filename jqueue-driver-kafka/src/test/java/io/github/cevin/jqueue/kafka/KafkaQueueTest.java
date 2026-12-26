package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.delay.DelayedJobStore;
import io.github.cevin.jqueue.core.delay.InMemoryDelayedJobStore;
import io.github.cevin.jqueue.core.event.QueueInterceptor;
import io.github.cevin.jqueue.core.event.QueueLogEvent;
import io.github.cevin.jqueue.core.job.DispatchResult;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class KafkaQueueTest {

    @Mock
    private KafkaProducer<String, String> producer;

    @Mock
    private KafkaConsumer<String, String> consumer;

    private RecordMetadata metadata(String topic, int partition, long offset) {
        return new RecordMetadata(new TopicPartition(topic, partition), offset, 0, 0L, 0, 0);
    }

    @Test
    void pushPopDeleteAndImmediateReleaseTrackAttempts() {
        try (QueueManager manager = new QueueManager()) {
            InMemoryDelayedJobStore delayedStore = new InMemoryDelayedJobStore();
            manager.registerProvider(new KafkaQueueServiceProvider(producer, consumer, delayedStore));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("kafka", "kafka")
                    .defaultQueue("orders")
                    .option("delayPollIntervalMillis", 0L)
                    .build());

            when(producer.send(any(ProducerRecord.class)))
                    .thenReturn(CompletableFuture.completedFuture(metadata("orders", 0, 42L)));

            Queue queue = manager.connection("kafka");
            JobPayload payload = JobPayload.builder().id("k1").queue("orders").handler("order-created").data("1001").build();
            DispatchResult res = queue.push("orders", payload);

            assertTrue(res.isSuccess());
            assertEquals("orders:0:42", res.jobId());

            String raw = manager.getSerializer().serializePayload(payload);
            ConsumerRecord<String, String> record = new ConsumerRecord<>("orders", 0, 42L, null, raw);
            record.headers().add(KafkaQueue.ATTEMPTS_HEADER, "2".getBytes(StandardCharsets.UTF_8));
            TopicPartition tp = new TopicPartition("orders", 0);

            when(consumer.poll(any(Duration.class)))
                    .thenReturn(new ConsumerRecords<>(Map.of(tp, List.of(record))));

            Job job = queue.pop("orders");
            assertNotNull(job);
            assertEquals("orders:0:42", job.getJobId());
            assertEquals(2, job.attempts());

            // Immediate release republishes with attempts=3 and commits offset 43
            job.release(Duration.ZERO);

            @SuppressWarnings("unchecked")
            ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
            verify(producer, times(2)).send(captor.capture());
            byte[] headerVal = captor.getAllValues().get(1).headers().lastHeader(KafkaQueue.ATTEMPTS_HEADER).value();
            assertEquals("3", new String(headerVal, StandardCharsets.UTF_8));
            verify(consumer).commitSync(anyMap());
        }
    }

    @Test
    void delayedJobsUseExplicitDelayedJobStoreAndForwardBackToKafka() {
        try (QueueManager manager = new QueueManager()) {
            InMemoryDelayedJobStore delayedStore = new InMemoryDelayedJobStore();
            manager.registerProvider(new KafkaQueueServiceProvider(producer, consumer, delayedStore));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("kafka", "kafka")
                    .defaultQueue("events")
                    .option("delayPollIntervalMillis", 0L)
                    .option("delayPollBatchSize", 10)
                    .build());

            KafkaQueue queue = manager.connection("kafka").unwrap(KafkaQueue.class);
            String duePayload = manager.getSerializer().serializePayload(
                    JobPayload.builder().id("d1").queue("events").handler("h").data("due").build()
            );
            delayedStore.store("events", duePayload, Instant.now().getEpochSecond() - 1L);

            when(producer.send(any(ProducerRecord.class)))
                    .thenReturn(CompletableFuture.completedFuture(metadata("events", 0, 7L)));

            int forwarded = queue.forwardDueDelayedJobs("events");
            assertEquals(1, forwarded);
            assertEquals(0L, delayedStore.count("events"));
            verify(producer).send(any(ProducerRecord.class));
        }
    }

    @Test
    void laterWithoutDelayedStoreReturnsFailedWithQueueException() {
        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new KafkaQueueServiceProvider(producer, consumer, null));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("kafka", "kafka").defaultQueue("events").build());

            Queue queue = manager.connection("kafka");
            JobPayload payload = JobPayload.builder().id("x1").handler("h").data("d").build();
            DispatchResult res = queue.later("events", Duration.ofSeconds(10), payload);

            assertFalse(res.isSuccess());
            assertTrue(res.hasException());
            assertInstanceOf(QueueException.class, res.exception());
        }
    }

    @Test
    void forwardFailureRestoresPayloadAndEmitsLogEvent() {
        try (QueueManager manager = new QueueManager()) {
            DelayedJobStore delayedStore = new InMemoryDelayedJobStore();
            List<QueueLogEvent> logs = new ArrayList<>();
            manager.addInterceptor(new QueueInterceptor() {
                @Override
                public boolean onLog(QueueLogEvent event) {
                    logs.add(event);
                    return false;
                }
            });
            manager.registerProvider(new KafkaQueueServiceProvider(producer, consumer, delayedStore));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("kafka", "kafka")
                    .defaultQueue("events")
                    .option("delayPollIntervalMillis", 0L)
                    .build());

            String raw = manager.getSerializer().serializePayload(
                    JobPayload.builder().id("f1").queue("events").handler("h").data("retry").build()
            );
            delayedStore.store("events", raw, Instant.now().getEpochSecond() - 1L);
            when(producer.send(any(ProducerRecord.class)))
                    .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));

            KafkaQueue queue = manager.connection("kafka").unwrap(KafkaQueue.class);
            assertEquals(0, queue.forwardDueDelayedJobs("events"));
            assertEquals(1L, delayedStore.count("events"));
            assertTrue(logs.stream().anyMatch(e -> e.category() == QueueLogEvent.Category.DELAY_FORWARD_ERROR));
        }
    }
}
