package io.github.cevin.jqueue.memory;

import io.github.cevin.jqueue.core.queue.Queue;

import io.github.cevin.jqueue.core.queue.AbstractQueue;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.serialization.JobSerializer;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Deque;
import java.util.LinkedList;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe in-memory queue driver supporting immediate, delayed,
 * reservation (visibility timeout), release, delete, and recovery of expired jobs.
 * Great for zero-dependency demos, local dev, and integration tests.
 */
public class MemoryQueue extends AbstractQueue {

    private final Duration retryAfter;
    private final Map<String, QueueBucket> buckets = new ConcurrentHashMap<>();
    private final AtomicLong sequence = new AtomicLong(0L);

    public MemoryQueue(String connectionName,
                       String defaultQueue,
                       Duration retryAfter,
                       JobSerializer serializer) {

        super(connectionName, defaultQueue, serializer);
        this.retryAfter = (retryAfter == null || retryAfter.isNegative()) ? Duration.ofSeconds(90) : retryAfter;

    }

    public Duration getRetryAfter() {
        return retryAfter;
    }

    private QueueBucket bucket(String queue) {
        return buckets.computeIfAbsent(resolveQueue(queue), k -> new QueueBucket());
    }

    @Override
    protected String doPush(String queue, JobPayload payload) {

        String raw = serializePayload(payload);
        enqueue(queue, payload.getId(), raw, Instant.now());
        return payload.getId();

    }

    @Override
    public String pushRaw(String queue, String rawPayload) {

        String targetQueue = resolveQueue(queue);
        JobPayload payload = deserializePayload(rawPayload);
        enqueue(targetQueue, payload.getId(), rawPayload, Instant.now());
        return payload.getId();

    }

    @Override
    protected String doLater(String queue, Duration delay, JobPayload payload) {

        String raw = serializePayload(payload);
        enqueue(queue, payload.getId(), raw, Instant.now().plus(delay));
        return payload.getId();

    }

    private void enqueue(String queue, String id, String rawBody, Instant availableAt) {

        QueueBucket b = bucket(queue);
        synchronized (b) {
            Entry entry = new Entry(id, rawBody, availableAt, 0, sequence.incrementAndGet());

            if (!availableAt.isAfter(Instant.now())) {
                b.ready.addLast(entry);
            } else {
                b.delayed.add(entry);
            }
        }

    }

    @Override
    protected Job doPop(String queue) {

        QueueBucket b = bucket(queue);
        Instant now = Instant.now();
        synchronized (b) {
            migrateExpired(b, now);
            Entry entry = b.ready.pollFirst();

            if (entry == null) {
                return null;
            }

            entry.attempts++;
            entry.reservedUntil = now.plus(retryAfter);
            b.reserved.add(entry);
            JobPayload payload = deserializePayload(entry.rawBody);
            return new MemoryJob(this, entry, queue, getConnectionName(), payload);
        }

    }

    void deleteEntry(String queue, Entry entry) {

        QueueBucket b = bucket(queue);
        synchronized (b) {
            b.reserved.remove(entry);
            b.ready.remove(entry);
            b.delayed.remove(entry);
        }

    }

    void releaseEntry(String queue, Entry entry, Duration delay) {

        QueueBucket b = bucket(queue);
        Instant now = Instant.now();
        synchronized (b) {
            b.reserved.remove(entry);
            entry.reservedUntil = null;
            entry.availableAt = now.plus(delay);

            if (!entry.availableAt.isAfter(now)) {
                b.ready.addLast(entry);
            } else {
                b.delayed.add(entry);
            }
        }

    }

    private void migrateExpired(QueueBucket b, Instant now) {

        while (!b.delayed.isEmpty() && !b.delayed.peek().availableAt.isAfter(now)) {
            b.ready.addLast(b.delayed.poll());
        }

        while (!b.reserved.isEmpty() && b.reserved.peek().reservedUntil != null
                && !b.reserved.peek().reservedUntil.isAfter(now)) {
            Entry expired = b.reserved.poll();
            expired.reservedUntil = null;
            b.ready.addLast(expired);
        }

    }

    @Override
    public long size(String queue) {

        QueueBucket b = bucket(queue);
        synchronized (b) {
            return b.ready.size() + b.delayed.size() + b.reserved.size();
        }

    }

    public void clear(String queue) {

        QueueBucket b = bucket(queue);
        synchronized (b) {
            b.ready.clear();
            b.delayed.clear();
            b.reserved.clear();
        }

    }

    public void clearAll() {
        buckets.clear();
    }

    static final class Entry {
        final String id;
        final String rawBody;
        final long seq;
        Instant availableAt;
        Instant reservedUntil;
        int attempts;

        Entry(String id, String rawBody, Instant availableAt, int attempts, long seq) {

            this.id = id;
            this.rawBody = rawBody;
            this.availableAt = availableAt;
            this.attempts = attempts;
            this.seq = seq;

        }
    }

    private static final class QueueBucket {
        final Deque<Entry> ready = new LinkedList<>();
        final PriorityQueue<Entry> delayed = new PriorityQueue<>(
                Comparator.comparing((Entry e) -> e.availableAt).thenComparingLong(e -> e.seq)
        );
        final PriorityQueue<Entry> reserved = new PriorityQueue<>(
                Comparator.comparing((Entry e) -> e.reservedUntil != null ? e.reservedUntil : Instant.MAX)
                        .thenComparingLong(e -> e.seq)
        );
    }
}
