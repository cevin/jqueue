package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class KafkaPartitionTest {

    private final QueueManager manager = new QueueManager();
    private final TopicPartition first = new TopicPartition("orders", 0);
    private final TopicPartition second = new TopicPartition("orders", 1);

    @Mock
    private KafkaProducer<String, String> producer;
    @Mock
    private Consumer<String, String> consumer;

    @AfterEach
    void close() {
        manager.close();
    }

    private KafkaQueue queue(String mode, int limit) {

        var config = QueueConnectionConfig.builder("test", "kafka")
                .option("producer", producer).option("consumer", consumer)
                .option("maxInFlightPerPartition", limit);

        if (mode != null) {
            config.option("partitionMode", mode);
        }

        return (KafkaQueue) new KafkaConnector(manager).connect(config.build());

    }

    private ConsumerRecord<String, String> record(TopicPartition partition, long offset) {

        String raw = manager.getSerializer().serializePayload(JobPayload.builder().handler("ship").build());
        return new ConsumerRecord<>(partition.topic(), partition.partition(), offset, null, raw);

    }

    @Test
    void serialIsDefaultAndDoesNotBlockOtherPartitions() {

        KafkaQueue queue = queue(null, 8);
        assertEquals(KafkaPartitionMode.SERIAL, queue.getPartitionMode());
        assertEquals(1, queue.getMaxInFlightPerPartition());
        when(consumer.assignment()).thenReturn(Set.of(first, second));
        when(consumer.poll(any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(
                first, List.of(record(first, 10), record(first, 11)), second, List.of(record(second, 5)))),
                ConsumerRecords.empty());

        Job a = queue.pop("orders");
        Job b = queue.pop("orders");
        assertEquals(Set.of("orders:0:10", "orders:1:5"), Set.of(a.getJobId(), b.getJobId()));
        assertNull(queue.pop("orders"));
        verify(consumer).pause(Set.of(first));
        verify(consumer).pause(Set.of(second));
        assertEquals(1, queue.size("orders"));

        a.delete();
        b.delete();
        Job next = queue.pop("orders");
        assertEquals("orders:0:11", next.getJobId());
        next.fail(new IllegalStateException("failed"));
        verify(consumer).commitSync(Map.of(first, new OffsetAndMetadata(12)));
        assertNull(queue.pop("orders"));
        verify(consumer).resume(Set.of(first));

    }

    @Test
    void parallelWaitsForPrefixEvenWhenOffsetsHaveGaps() {

        KafkaQueue queue = queue("parallel", 2);
        when(consumer.poll(any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(first,
                List.of(record(first, 10), record(first, 15), record(first, 20)))), ConsumerRecords.empty());

        Job slow = queue.pop("orders");
        Job fast = queue.pop("orders");
        fast.delete();
        verify(consumer, never()).commitSync(anyMap());
        assertNull(queue.pop("orders"));

        slow.delete();
        verify(consumer).commitSync(Map.of(first, new OffsetAndMetadata(16)));
        queue.pop("orders").delete();
        verify(consumer).commitSync(Map.of(first, new OffsetAndMetadata(21)));
        verify(consumer, times(2)).commitSync(anyMap());

    }

    @Test
    void failedCommitRetriesOnPollWithoutReplayingOrSkippingTheHead() {

        KafkaQueue queue = queue("serial", 1);
        when(consumer.poll(any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(first,
                List.of(record(first, 10), record(first, 11)))), ConsumerRecords.empty());
        doThrow(new TimeoutException("retry")).doNothing().when(consumer).commitSync(anyMap());

        queue.pop("orders").delete();
        assertEquals("orders:0:11", queue.pop("orders").getJobId());
        verify(consumer, times(2)).commitSync(Map.of(first, new OffsetAndMetadata(11)));
        verifyNoInteractions(producer);

    }

    @Test
    void revokedJobCannotAcknowledgeOrRepublishAfterReassignment() {

        KafkaQueue queue = queue("parallel", 3);
        when(consumer.poll(any(Duration.class))).thenReturn(
                new ConsumerRecords<>(Map.of(first, List.of(record(first, 10), record(first, 11)))),
                new ConsumerRecords<>(Map.of(first, List.of(record(first, 10)))));

        Job stale = queue.pop("orders");
        var listener = ArgumentCaptor.forClass(ConsumerRebalanceListener.class);
        verify(consumer).subscribe(eq(Set.of("orders")), listener.capture());
        listener.getValue().onPartitionsRevoked(List.of(first));
        listener.getValue().onPartitionsAssigned(List.of(first));
        Job current = queue.pop("orders");
        assertEquals(stale.getJobId(), current.getJobId());

        assertThrows(QueueException.class, stale::delete);
        assertThrows(QueueException.class, stale::release);
        verifyNoInteractions(producer);
        verify(consumer, never()).commitSync(anyMap());
        current.delete();
        verify(consumer).commitSync(Map.of(first, new OffsetAndMetadata(11)));

    }

    @Test
    void failedRetryPublishPreservesTheOriginal() {

        KafkaQueue queue = queue("serial", 1);
        when(consumer.poll(any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(first,
                List.of(record(first, 1), record(first, 2)))));
        when(producer.send(any(ProducerRecord.class))).thenReturn(
                CompletableFuture.failedFuture(new IllegalStateException("unavailable")));

        Job job = queue.pop("orders");
        assertThrows(QueueException.class, job::release);
        verify(consumer, never()).commitSync(anyMap());
        Job retry = queue.pop("orders");
        assertEquals(job.getJobId(), retry.getJobId());
        assertThrows(QueueException.class, job::delete);
        retry.delete();
        assertEquals("orders:0:2", queue.pop("orders").getJobId());

    }

    @Test
    void rejectsInvalidSettingsBeforeOpeningClients() {

        assertThrows(QueueException.class, () -> queue("unsupported", 5));
        assertThrows(QueueException.class, () -> queue("parallel", 0));
        assertNull(KafkaPartitionMode.fromCode(null));
        assertEquals(KafkaPartitionMode.PARALLEL, KafkaPartitionMode.fromCode("PARALLEL"));

    }
}
