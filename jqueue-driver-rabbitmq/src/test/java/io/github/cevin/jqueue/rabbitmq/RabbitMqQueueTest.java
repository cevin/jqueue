package io.github.cevin.jqueue.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.GetResponse;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.QueueManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class RabbitMqQueueTest {

    @Mock
    private Connection connection;

    @Mock
    private Channel channel;

    @Test
    void opensFactoryConnectionOnlyOnFirstUse() throws Exception {

        ConnectionFactory factory = mock(ConnectionFactory.class);
        when(factory.newConnection()).thenReturn(connection);

        try (QueueManager manager = new QueueManager()) {

            manager.registerProvider(new RabbitMqQueueServiceProvider(null, factory));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("rabbit", "rabbitmq").build());
            verifyNoInteractions(factory);
            assertSame(manager.connection("rabbit"), manager.connection("rabbit"));
            verify(factory).newConnection();

        }

    }

    @Test
    void publishesDelayedReadsAcksAndReleasesWithAttempts() throws Exception {
        when(connection.createChannel()).thenReturn(channel);
        when(channel.isOpen()).thenReturn(true);

        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new RabbitMqQueueServiceProvider(connection));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("rabbit", "rabbitmq").build());

            Queue queue = manager.connection("rabbit");
            JobPayload payload = JobPayload.builder().id("r1").handler("demo").data("x").build();
            String raw = manager.getSerializer().serializePayload(payload);

            assertEquals("r1", queue.push("tasks", payload).jobId());
            verify(channel).queueDeclare("tasks", true, false, false, null);
            verify(channel).basicPublish(eq(""), eq("tasks"), any(AMQP.BasicProperties.class), any(byte[].class));

            queue.later("tasks", Duration.ofSeconds(5), payload);
            verify(channel).queueDeclare(eq("tasks.delay"), eq(true), eq(false), eq(false), anyMap());
            verify(channel).basicPublish(eq(""), eq("tasks.delay"), any(AMQP.BasicProperties.class), any(byte[].class));

            AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                    .headers(Map.of(RabbitMqQueue.ATTEMPTS_HEADER, 2))
                    .build();
            Envelope envelope = new Envelope(42L, false, "", "tasks");
            when(channel.basicGet("tasks", false))
                    .thenReturn(new GetResponse(envelope, props, raw.getBytes(StandardCharsets.UTF_8), 0));

            Job job = queue.pop("tasks");
            assertNotNull(job);
            assertEquals(2, job.attempts());

            job.release(Duration.ofSeconds(3));
            verify(channel).basicAck(42L, false);

            when(channel.messageCount("tasks")).thenReturn(7L);
            assertEquals(7L, queue.size("tasks"));
        }
    }
}
