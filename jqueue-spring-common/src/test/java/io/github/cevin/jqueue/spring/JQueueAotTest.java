package io.github.cevin.jqueue.spring;

import io.github.cevin.jqueue.spring.aot.JQueueBeanFactoryAotProcessor;
import io.github.cevin.jqueue.spring.aot.JQueueRuntimeHintsRegistrar;

import io.github.cevin.jqueue.core.flow.JobBatch;
import io.github.cevin.jqueue.core.flow.JobChain;
import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.consumer.JQueueJob;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.aot.generate.GenerationContext;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.beans.factory.aot.BeanFactoryInitializationAotContribution;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.*;

class JQueueAotTest {

    public record ListenerPayload(String orderId) {
    }

    public record ConsumerPayload(String email) {
    }

    static class SampleListenerBean {
        @QueueListener(queue = "orders")
        public void onOrder(ListenerPayload payload, JobContext context) {
        }
    }

    static class SampleConsumerBean implements QueueConsumer<ConsumerPayload> {
        @Override
        public void handle(ConsumerPayload payload, JobContext context) {
        }
    }

    static class SampleSelfContainedJob implements JQueueJob {
        @Override
        public void handle(JobContext context) {
        }
    }

    @Test
    void runtimeHintsRegistrarRegistersCoreModelsAndSpiResource() throws Exception {
        RuntimeHints hints = new RuntimeHints();
        new JQueueRuntimeHintsRegistrar().registerHints(hints, getClass().getClassLoader());

        assertTrue(RuntimeHintsPredicates.reflection().onType(JobPayload.class).test(hints));
        assertTrue(RuntimeHintsPredicates.reflection().onType(JobChain.ChainStep.class).test(hints));
        assertTrue(RuntimeHintsPredicates.reflection().onType(JobBatch.class).test(hints));
        assertTrue(RuntimeHintsPredicates.resource()
                .forResource("META-INF/services/io.github.cevin.jqueue.core.QueueServiceProvider")
                .test(hints));
        assertTrue(RuntimeHintsPredicates.reflection()
                .onType(io.github.cevin.jqueue.sqs.AwsSdkSqsAdapter.class)
                .test(hints));
        assertTrue(RuntimeHintsPredicates.reflection()
                .onConstructor(io.github.cevin.jqueue.sqs.AwsSdkSqsAdapter.class
                        .getDeclaredConstructor(software.amazon.awssdk.services.sqs.SqsClient.class, boolean.class))
                .invoke()
                .test(hints));
    }

    @Test
    void beanFactoryAotProcessorRegistersListenerMethodsAndPayloadTypes() throws Exception {
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
        beanFactory.registerBeanDefinition("sampleListener", new RootBeanDefinition(SampleListenerBean.class));
        beanFactory.registerBeanDefinition("sampleConsumer", new RootBeanDefinition(SampleConsumerBean.class));
        beanFactory.registerBeanDefinition("sampleJob", new RootBeanDefinition(SampleSelfContainedJob.class));

        JQueueBeanFactoryAotProcessor processor = new JQueueBeanFactoryAotProcessor();
        BeanFactoryInitializationAotContribution contribution = processor.processAheadOfTime(beanFactory);
        assertNotNull(contribution);

        RuntimeHints hints = new RuntimeHints();
        GenerationContext generationContext = Mockito.mock(GenerationContext.class);
        Mockito.when(generationContext.getRuntimeHints()).thenReturn(hints);
        contribution.applyTo(generationContext, null);

        Method listenerMethod = SampleListenerBean.class.getMethod("onOrder", ListenerPayload.class, JobContext.class);
        assertTrue(RuntimeHintsPredicates.reflection().onMethod(listenerMethod).invoke().test(hints));
        assertTrue(RuntimeHintsPredicates.reflection().onType(ListenerPayload.class).test(hints));
        assertTrue(RuntimeHintsPredicates.reflection().onType(ConsumerPayload.class).test(hints));
        assertTrue(RuntimeHintsPredicates.reflection().onType(SampleSelfContainedJob.class).test(hints));
    }
}
