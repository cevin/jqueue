package io.github.cevin.jqueue.kafka;

import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class KafkaPartitionIT {

    private final String server = System.getProperty("kafka.it.server", "127.0.0.1:9092");
    private final String topic = "jqueue-it-" + UUID.randomUUID();

    private KafkaQueue connect(QueueManager manager, String mode) {

        manager.registerProvider(new KafkaQueueServiceProvider()).boot();
        manager.addConnectionConfig(QueueConnectionConfig.builder("test", "kafka")
                .option("bootstrapServers", server)
                .option("groupId", topic + "-" + mode)
                .option("partitionMode", mode)
                .option("pollTimeoutMillis", 100)
                .build());
        return manager.connection("test").unwrap(KafkaQueue.class);

    }

    private Job next(KafkaQueue queue) {

        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();

        while (System.nanoTime() < deadline) {
            Job job = queue.pop(topic);

            if (job != null) {
                return job;
            }

        }

        throw new AssertionError("Timed out polling " + topic);

    }

    @Test
    void twoMembersOfOneGroupSplitPartitionsAndTakeOverUncommittedWork() throws Exception {

        Map<String, Object> props = Map.of("bootstrap.servers", server, "request.timeout.ms", 10000);
        String group = topic + "-parallel";

        try (Admin admin = Admin.create(props); QueueManager left = new QueueManager()) {

            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1))).all().get(20, TimeUnit.SECONDS);

            try {

                KafkaQueue first = connect(left, "parallel");
                String unfinished;

                try (QueueManager right = new QueueManager();
                     var producer = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {

                    KafkaQueue second = connect(right, "parallel");
                    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();

                    while (true) {
                        first.pop(topic);
                        second.pop(topic);
                        var members = admin.describeConsumerGroups(List.of(group)).all()
                                .get(10, TimeUnit.SECONDS).get(group).members();

                        if (members.size() == 2 && members.stream().allMatch(m -> m.assignment().topicPartitions().size() == 1)) {
                            break;
                        }

                        assertTrue(System.nanoTime() < deadline, "Expected two assigned consumers");
                    }

                    for (int partition = 0; partition < 2; partition++) {
                        String raw = left.getSerializer().serializePayload(JobPayload.builder().handler("test").build());
                        producer.send(new ProducerRecord<>(topic, partition, null, raw)).get(10, TimeUnit.SECONDS);
                    }

                    Job completed = next(first);
                    unfinished = next(second).getJobId();
                    assertNotEquals(completed.getJobId(), unfinished);
                    completed.delete();

                }

                Job replay = next(first);
                assertEquals(unfinished, replay.getJobId());
                replay.delete();

            } finally {
                admin.deleteTopics(List.of(topic)).all().get(20, TimeUnit.SECONDS);
            }

        }

    }

    @Test
    void verifiesCommitBoundaryAfterConsumerRestart() throws Exception {

        Map<String, Object> props = Map.of("bootstrap.servers", server, "request.timeout.ms", 10000);

        try (Admin admin = Admin.create(props); QueueManager setup = new QueueManager()) {

            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(20, TimeUnit.SECONDS);

            try {

                try (var producer = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {

                    for (int i = 0; i < 3; i++) {
                        String raw = setup.getSerializer().serializePayload(JobPayload.builder().handler("test").build());
                        producer.send(new ProducerRecord<>(topic, 0, null, raw)).get(15, TimeUnit.SECONDS);
                    }

                }

                try (QueueManager manager = new QueueManager()) {

                    KafkaQueue serial = connect(manager, "serial");
                    Job first = next(serial);
                    assertNull(serial.pop(topic));
                    first.delete();
                    assertEquals(topic + ":0:1", next(serial).getJobId());

                }

                try (QueueManager manager = new QueueManager()) {

                    KafkaQueue parallel = connect(manager, "parallel");
                    assertEquals(topic + ":0:0", next(parallel).getJobId());
                    next(parallel).delete();

                }

                // Offset 1 finished before 0. The new member must replay the unfinished prefix.
                try (QueueManager manager = new QueueManager()) {

                    KafkaQueue parallel = connect(manager, "parallel");
                    Job first = next(parallel);
                    assertEquals(topic + ":0:0", first.getJobId());
                    next(parallel).delete();
                    first.delete();

                }

                try (QueueManager manager = new QueueManager()) {

                    KafkaQueue parallel = connect(manager, "parallel");
                    assertEquals(topic + ":0:2", next(parallel).getJobId());

                }

            } finally {
                admin.deleteTopics(List.of(topic)).all().get(20, TimeUnit.SECONDS);
            }

        }

    }
}
