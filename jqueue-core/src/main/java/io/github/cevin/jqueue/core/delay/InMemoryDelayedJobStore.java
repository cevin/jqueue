package io.github.cevin.jqueue.core.delay;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe in-memory {@link DelayedJobStore} for testing or single-process deployments.
 */
public class InMemoryDelayedJobStore implements DelayedJobStore {

    private record Entry(String id, String rawPayload, long availableAtEpochSeconds) {
    }

    private final Map<String, PriorityQueue<Entry>> buckets = new ConcurrentHashMap<>();

    private PriorityQueue<Entry> bucket(String queue) {

        String key = (queue == null || queue.isBlank()) ? "default" : queue;
        return buckets.computeIfAbsent(key,
                k -> new PriorityQueue<>(Comparator.comparingLong(Entry::availableAtEpochSeconds)));

    }

    @Override
    public String store(String queue, String rawPayload, long availableAtEpochSeconds) {

        String id = UUID.randomUUID().toString();
        PriorityQueue<Entry> pq = bucket(queue);

        synchronized (pq) {
            pq.offer(new Entry(id, rawPayload, availableAtEpochSeconds));
        }

        return id;

    }

    @Override
    public List<String> claimDue(String queue, long nowEpochSeconds, int limit) {

        if (limit <= 0) {
            return List.of();
        }

        PriorityQueue<Entry> pq = bucket(queue);
        List<String> due = new ArrayList<>();

        synchronized (pq) {
            while (!pq.isEmpty() && due.size() < limit) {
                Entry head = pq.peek();

                if (head.availableAtEpochSeconds() > nowEpochSeconds) {
                    break;
                }

                pq.poll();
                due.add(head.rawPayload());
            }
        }

        return due;

    }

    @Override
    public long count(String queue) {

        PriorityQueue<Entry> pq = bucket(queue);

        synchronized (pq) {
            return pq.size();
        }

    }
}
