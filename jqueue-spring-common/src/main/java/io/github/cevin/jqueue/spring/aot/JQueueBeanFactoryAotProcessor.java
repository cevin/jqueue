package io.github.cevin.jqueue.spring.aot;

import io.github.cevin.jqueue.spring.QueueListener;

import io.github.cevin.jqueue.core.job.JobContext;
import io.github.cevin.jqueue.core.consumer.QueueConsumer;
import io.github.cevin.jqueue.core.consumer.JQueueJob;
import org.springframework.aot.hint.BindingReflectionHintsRegistrar;
import org.springframework.aot.hint.ExecutableMode;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.beans.factory.aot.BeanFactoryInitializationAotContribution;
import org.springframework.beans.factory.aot.BeanFactoryInitializationAotProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.ResolvableType;
import org.springframework.core.annotation.AnnotatedElementUtils;

import java.lang.reflect.Method;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Spring AOT processor that scans all bean definitions at build time and automatically
 * registers reflection hints for:
 * <ul>
 *     <li>{@link QueueListener}-annotated methods (executable invocation hint + payload binding hint)</li>
 *     <li>{@link QueueConsumer} generic payload types {@code T}</li>
 *     <li>{@link JQueueJob} subclasses registered as beans</li>
 * </ul>
 */
public class JQueueBeanFactoryAotProcessor implements BeanFactoryInitializationAotProcessor {

    private static final BindingReflectionHintsRegistrar BINDING_HINTS = new BindingReflectionHintsRegistrar();

    @Override
    public BeanFactoryInitializationAotContribution processAheadOfTime(ConfigurableListableBeanFactory beanFactory) {

        Set<Method> listenerMethods = new LinkedHashSet<>();
        Set<Class<?>> payloadTypes = new LinkedHashSet<>();

        for (String beanName : beanFactory.getBeanDefinitionNames()) {
            Class<?> beanType = beanFactory.getType(beanName, false);

            if (beanType == null) {
                continue;
            }

            // 1) Discover @QueueListener methods and their payload parameter types
            Map<Method, QueueListener> methods = MethodIntrospector.selectMethods(
                    beanType,
                    (MethodIntrospector.MetadataLookup<QueueListener>) m ->
                            AnnotatedElementUtils.findMergedAnnotation(m, QueueListener.class)
            );

            for (Method method : methods.keySet()) {
                listenerMethods.add(method);
                Class<?> payloadType = resolvePayloadType(method);

                if (payloadType != null && payloadType != Void.class && payloadType != String.class) {
                    payloadTypes.add(payloadType);
                }
            }

            // 2) Discover QueueConsumer<T> generic payload types
            if (QueueConsumer.class.isAssignableFrom(beanType)) {
                Class<?> genericPayload = ResolvableType.forClass(beanType)
                        .as(QueueConsumer.class)
                        .getGeneric(0)
                        .resolve();
                if (genericPayload != null && genericPayload != Object.class
                        && genericPayload != Void.class && genericPayload != String.class) {
                    payloadTypes.add(genericPayload);
                }
            }

            // 3) Discover self-contained JQueueJob subclasses registered as beans
            if (JQueueJob.class.isAssignableFrom(beanType) && beanType != JQueueJob.class) {
                payloadTypes.add(beanType);
            }
        }

        if (listenerMethods.isEmpty() && payloadTypes.isEmpty()) {
            return null;
        }

        return (generationContext, beanFactoryInitializationCode) -> {
            RuntimeHints hints = generationContext.getRuntimeHints();

            for (Method method : listenerMethods) {
                hints.reflection().registerMethod(method, ExecutableMode.INVOKE);
            }

            for (Class<?> payloadType : payloadTypes) {
                BINDING_HINTS.registerReflectionHints(hints.reflection(), payloadType);
            }
        };

    }

    private static Class<?> resolvePayloadType(Method method) {

        Class<?>[] params = method.getParameterTypes();

        if (params.length == 0) {
            return Void.class;
        }

        if (params.length == 1) {
            return JobContext.class.isAssignableFrom(params[0]) ? Void.class : params[0];
        }

        return JobContext.class.isAssignableFrom(params[0]) ? params[1] : params[0];

    }
}
