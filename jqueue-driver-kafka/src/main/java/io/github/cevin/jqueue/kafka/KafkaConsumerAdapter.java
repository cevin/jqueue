package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.QueueException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * Partition scheduling for one Kafka consumer. KafkaQueue serializes all access with pollLock.
 * Offsets can have gaps, so the completion window follows delivery order, not offset arithmetic.
 */
final class KafkaConsumerAdapter {

    private final Consumer<String, String> consumer;
    private final int windowSize;
    private final BiConsumer<TopicPartition, KafkaException> commitError;
    private final Map<TopicPartition, Window> windows = new LinkedHashMap<>();

    KafkaConsumerAdapter(Consumer<String, String> consumer, int windowSize,
                         BiConsumer<TopicPartition, KafkaException> commitError) {

        this.consumer = consumer;
        this.windowSize = windowSize;
        this.commitError = commitError;

    }

    Delivery poll(String topic, Duration timeout) {

        // Retry a failed commit without rerunning an already completed business operation.
        for (var entry : windows.entrySet()) {

            if (entry.getValue().commitPending) {
                commitPrefix(entry.getKey(), entry.getValue());
            }

        }

        Delivery next = take(topic);

        if (next != null) {
            return next;
        }

        // Keep polling for group events, but avoid prefetching another batch for a blocked partition.
        for (TopicPartition partition : consumer.assignment()) {
            Window window = windows.get(partition);

            if (window == null) {
                continue;
            }

            boolean pause = window.commitPending || !window.ready.isEmpty() || window.active.size() >= windowSize;

            if (pause && !window.paused) {
                consumer.pause(Set.of(partition));
            } else if (!pause && window.paused) {
                consumer.resume(Set.of(partition));
            }

            window.paused = pause;
        }

        ConsumerRecords<String, String> records = consumer.poll(timeout);

        if (records != null) {

            for (TopicPartition partition : records.partitions()) {
                Window window = windows.computeIfAbsent(partition, key -> new Window());
                window.ready.addAll(records.records(partition));
            }

        }

        return take(topic);

    }

    private Delivery take(String topic) {

        for (var entry : windows.entrySet()) {
            Window window = entry.getValue();

            if (!entry.getKey().topic().equals(topic) || window.commitPending) {
                continue;
            }

            if (!window.retry.isEmpty()) {
                return window.retry.removeFirst().current;
            }

            if (!window.ready.isEmpty() && window.active.size() < windowSize) {
                Slot slot = new Slot();
                slot.current = new Delivery(entry.getKey(), window.ready.removeFirst(), slot);
                window.active.addLast(slot);
                return slot.current;
            }

        }

        return null;

    }

    void revoke(Collection<TopicPartition> partitions) {

        for (TopicPartition partition : partitions) {
            Window window = windows.remove(partition);

            if (window != null) {
                window.active.forEach(slot -> slot.current = null);
            }

        }

    }

    void assigned() {

        // Kafka resets pause state on rebalance, including retained cooperative assignments.
        for (Window window : windows.values()) {
            window.paused = false;
        }

    }

    void redeliver(Delivery delivery) {

        if (delivery.isActive()) {
            Slot slot = delivery.slot();
            // Replace the receipt so a previous invocation cannot acknowledge its own retry.
            slot.current = new Delivery(delivery.partition(), delivery.record(), slot);
            windows.get(delivery.partition()).retry.addLast(slot);
        }

    }

    // Compatibility path for code constructing KafkaJob directly. Normal polls pass the receipt directly.
    Delivery find(ConsumerRecord<String, String> record) {

        Window window = windows.get(new TopicPartition(record.topic(), record.partition()));

        if (window != null) {

            for (Slot slot : window.active) {

                if (slot.current != null && slot.current.record() == record) {
                    return slot.current;
                }

            }

        }

        throw new QueueException("Unknown Kafka delivery at offset " + record.offset());

    }

    void complete(Delivery delivery) {

        if (!delivery.isActive()) {
            throw new QueueException("Stale Kafka delivery: " + delivery.partition() + "@" + delivery.record().offset());
        }

        Slot slot = delivery.slot();
        slot.nextOffset = delivery.record().offset() + 1;
        slot.current = null;
        commitPrefix(delivery.partition(), windows.get(delivery.partition()));

    }

    private void commitPrefix(TopicPartition partition, Window window) {

        // A later completion must wait for every earlier delivery in this partition.
        long nextOffset = -1;

        for (Slot slot : window.active) {

            if (slot.current != null) {
                break;
            }

            nextOffset = slot.nextOffset;
        }

        if (nextOffset < 0) {
            return;
        }

        try {
            consumer.commitSync(Map.of(partition, new OffsetAndMetadata(nextOffset)));
        } catch (KafkaException ex) {
            window.commitPending = true;
            commitError.accept(partition, ex);
            return;
        }

        window.commitPending = false;

        while (!window.active.isEmpty() && window.active.getFirst().current == null) {
            window.active.removeFirst();
        }

    }

    long buffered(String topic) {

        long count = 0;

        for (var entry : windows.entrySet()) {

            if (entry.getKey().topic().equals(topic)) {
                count += entry.getValue().ready.size() + entry.getValue().retry.size();
            }

        }

        return count;

    }

    private static final class Window {

        private final Deque<ConsumerRecord<String, String>> ready = new ArrayDeque<>();
        private final Deque<Slot> active = new ArrayDeque<>();
        private final Deque<Slot> retry = new ArrayDeque<>();
        private boolean paused;
        private boolean commitPending;
    }

    // Each job points directly at its slot. Completing it takes O(1), and each slot leaves the deque once.
    private static final class Slot {

        private Delivery current;
        private long nextOffset;
    }

    record Delivery(TopicPartition partition, ConsumerRecord<String, String> record, Slot slot) {

        boolean isActive() {
            return slot.current == this;
        }
    }
}
