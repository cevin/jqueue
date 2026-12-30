package io.github.cevin.jqueue.spring.aot;

import io.github.cevin.jqueue.core.failed.FailedJobRecord;
import io.github.cevin.jqueue.core.flow.JobBatch;
import io.github.cevin.jqueue.core.flow.JobChain;
import io.github.cevin.jqueue.core.job.JobPayload;
import io.github.cevin.jqueue.core.lock.LockHandle;
import io.github.cevin.jqueue.core.event.QueueEvent;
import io.github.cevin.jqueue.core.event.QueueLogEvent;
import io.github.cevin.jqueue.core.admin.QueueSizeSnapshot;
import io.github.cevin.jqueue.core.admin.WorkerSnapshot;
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
                LockHandle.class,
                JobChain.ChainStep.class,
                JobBatch.class,
                FailedJobRecord.class,
                WorkerSnapshot.class,
                QueueSizeSnapshot.class,
                QueueEvent.class,
                QueueLogEvent.class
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
