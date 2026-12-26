package io.github.cevin.jqueue.spring;

import io.github.cevin.jqueue.core.FailedJobRecord;
import io.github.cevin.jqueue.core.JobBatch;
import io.github.cevin.jqueue.core.JobChain;
import io.github.cevin.jqueue.core.JobPayload;
import io.github.cevin.jqueue.core.QueueEvent;
import io.github.cevin.jqueue.core.QueueSizeSnapshot;
import io.github.cevin.jqueue.core.WorkerSnapshot;
import org.springframework.aot.hint.BindingReflectionHintsRegistrar;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;
import org.springframework.util.ClassUtils;

import java.util.List;

/**
 * Registers GraalVM / Spring AOT hints for JQueue core payloads, snapshots,
 * Java SPI resources, and optional framework integration classes.
 */
public class JQueueRuntimeHintsRegistrar implements RuntimeHintsRegistrar {

    private static final BindingReflectionHintsRegistrar BINDING_HINTS = new BindingReflectionHintsRegistrar();

    private static final List<String> OPTIONAL_TYPES = List.of(
            "org.springframework.jdbc.datasource.DataSourceUtils",
            "org.springframework.data.redis.connection.RedisConnectionFactory",
            "org.springframework.transaction.support.TransactionSynchronizationManager",
            "software.amazon.awssdk.services.sqs.SqsClient",
            "io.github.cevin.jqueue.sqs.AwsSdkSqsAdapter"
    );

    @Override
    public void registerHints(RuntimeHints hints, ClassLoader classLoader) {
        BINDING_HINTS.registerReflectionHints(
                hints.reflection(),
                JobPayload.class,
                JobChain.ChainStep.class,
                JobBatch.class,
                FailedJobRecord.class,
                WorkerSnapshot.class,
                QueueSizeSnapshot.class,
                QueueEvent.class
        );

        hints.resources().registerPattern("META-INF/services/io.github.cevin.jqueue.core.QueueServiceProvider");

        for (String optionalType : OPTIONAL_TYPES) {
            if ("io.github.cevin.jqueue.sqs.AwsSdkSqsAdapter".equals(optionalType)) {
                if (ClassUtils.isPresent("software.amazon.awssdk.services.sqs.SqsClient", classLoader)) {
                    hints.reflection().registerTypeIfPresent(
                            classLoader,
                            optionalType,
                            hint -> hint.withMembers(MemberCategory.INVOKE_DECLARED_CONSTRUCTORS)
                    );
                }
                continue;
            }
            hints.reflection().registerTypeIfPresent(
                    classLoader,
                    optionalType,
                    hint -> {}
            );
        }
    }
}
