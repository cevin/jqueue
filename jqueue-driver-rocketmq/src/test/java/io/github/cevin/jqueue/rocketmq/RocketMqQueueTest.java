package io.github.cevin.jqueue.rocketmq;

import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.queue.QueueConnectionConfig;
import io.github.cevin.jqueue.core.QueueManager;
import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class RocketMqQueueTest {

    @Mock
    private DefaultMQProducer producer;

    @Mock
    private DefaultLitePullConsumer consumer;

    @Test
    void mapsDelayLevelsCorrectly() {
        assertEquals(0, RocketMqQueue.resolveDelayLevel(Duration.ZERO));
        assertEquals(1, RocketMqQueue.resolveDelayLevel(Duration.ofSeconds(1)));
        assertEquals(2, RocketMqQueue.resolveDelayLevel(Duration.ofSeconds(4)));
        assertEquals(3, RocketMqQueue.resolveDelayLevel(Duration.ofSeconds(10)));
        assertEquals(5, RocketMqQueue.resolveDelayLevel(Duration.ofMinutes(1)));
        assertEquals(18, RocketMqQueue.resolveDelayLevel(Duration.ofHours(5)));
    }

    @Test
    void sendsAndPopsRocketMqMessages() throws Exception {
        SendResult sendResult = new SendResult();
        sendResult.setMsgId("MSG-1");
        when(producer.send(any(Message.class))).thenReturn(sendResult);

        try (QueueManager manager = new QueueManager()) {
            manager.registerProvider(new RocketMqQueueServiceProvider(producer, consumer));
            manager.boot();
            manager.addConnectionConfig(QueueConnectionConfig.builder("rocket", "rocketmq")
                    .option("tag", "order")
                    .option("pullBatchSize", 32)
                    .build());

            Queue queue = manager.connection("rocket");
            RocketMqQueue unwrapped = queue.unwrap(RocketMqQueue.class);
            assertEquals(32, unwrapped.getPullBatchSize());
            assertEquals("order", unwrapped.getTag());
            JobPayload payload = JobPayload.builder().id("rk1").handler("order").data("ok").build();
            String raw = manager.getSerializer().serializePayload(payload);

            assertEquals("MSG-1", queue.later("orders-topic", Duration.ofSeconds(10), payload).jobId());
            ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
            verify(producer).send(captor.capture());
            assertEquals("orders-topic", captor.getValue().getTopic());
            assertEquals("order", captor.getValue().getTags());
            assertEquals(3, captor.getValue().getDelayTimeLevel());

            MessageExt ext = new MessageExt();
            ext.setTopic("orders-topic");
            ext.setMsgId("MSG-1");
            ext.setBody(raw.getBytes(StandardCharsets.UTF_8));
            ext.putUserProperty(RocketMqQueue.ATTEMPTS_PROP, "2");
            when(consumer.poll(anyLong())).thenReturn(List.of(ext));

            Job job = queue.pop("orders-topic");
            assertNotNull(job);
            assertEquals("MSG-1", job.getJobId());
            assertEquals(2, job.attempts());
            verify(consumer).subscribe("orders-topic", "order");
        }
    }
}
