package io.github.cevin.jqueue.core.flow;

import io.github.cevin.jqueue.core.job.DispatchResult;
import io.github.cevin.jqueue.core.job.Job;
import io.github.cevin.jqueue.core.queue.Queue;
import io.github.cevin.jqueue.core.QueueDispatcher;
import io.github.cevin.jqueue.core.QueueException;
import io.github.cevin.jqueue.core.QueueManager;
import io.github.cevin.jqueue.core.serialization.JacksonJobSerializer;
import io.github.cevin.jqueue.core.serialization.JobSerializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Lightweight sequential job chain mirroring Laravel's {@code Bus::chain(...)}.
 * Runs step 0 first; when a step succeeds, {@link QueueWorker} automatically dispatches
 * the next step. If any step permanently fails, the chain stops and optionally invokes
 * the configured {@code catchHandler}.
 */
public final class JobChain {

    public static final String META_CHAIN_STEPS = "_jqueue_chain_steps";
    public static final String META_CHAIN_INDEX = "_jqueue_chain_index";
    public static final String META_CHAIN_CATCH = "_jqueue_chain_catch";
    public static final String META_CHAIN_CONNECTION = "_jqueue_chain_connection";
    public static final String META_CHAIN_QUEUE = "_jqueue_chain_queue";

    public record ChainStep(String handler, String data, String dataType, String connection, String queue) {
    }

    private final QueueManager queueManager;
    private final List<ChainStep> steps = new ArrayList<>();
    private String connectionName;
    private String queueName;
    private String catchHandler;
    private Duration initialDelay = Duration.ZERO;

    private JobChain(QueueManager queueManager) {
        this.queueManager = Objects.requireNonNull(queueManager, "queueManager must not be null");
    }

    public static JobChain create(QueueManager queueManager) {
        return new JobChain(queueManager);
    }

    public JobChain then(String handler, Object data) {
        return then(handler, data, null, null);
    }

    public JobChain then(String handler, Object data, String connection, String queue) {

        Objects.requireNonNull(handler, "handler must not be null");
        String serialized = queueManager.getSerializer().serializeData(data);
        String type = data == null ? null : data.getClass().getName();
        steps.add(new ChainStep(handler, serialized, type, connection, queue));
        return this;

    }

    public JobChain onConnection(String connectionName) {

        this.connectionName = connectionName;
        return this;

    }

    public JobChain onQueue(String queueName) {

        this.queueName = queueName;
        return this;

    }

    public JobChain delay(Duration delay) {

        this.initialDelay = (delay == null || delay.isNegative()) ? Duration.ZERO : delay;
        return this;

    }

    public JobChain onCatch(String catchHandler) {

        this.catchHandler = catchHandler;
        return this;

    }

    public DispatchResult dispatch() {

        if (steps.isEmpty()) {
            throw new IllegalArgumentException("JobChain must contain at least one step");
        }

        String stepsJson = serializeSteps(steps, queueManager.getSerializer());
        return dispatchStep(queueManager, steps, stepsJson, 0, connectionName, queueName, catchHandler, initialDelay);

    }

    public static void advanceOnSuccess(QueueManager manager, Job job) {

        String stepsJson = job.getPayload().getMetadata().get(META_CHAIN_STEPS);

        if (stepsJson == null || stepsJson.isBlank()) {
            return;
        }

        int currentIndex = parseIndex(job.getPayload().getMetadata().get(META_CHAIN_INDEX));
        List<ChainStep> steps = deserializeSteps(stepsJson, manager.getSerializer());
        int nextIndex = currentIndex + 1;

        if (nextIndex >= steps.size()) {
            return;
        }

        String defaultConn = job.getPayload().getMetadata().get(META_CHAIN_CONNECTION);
        String defaultQueue = job.getPayload().getMetadata().get(META_CHAIN_QUEUE);
        String catchHandler = job.getPayload().getMetadata().get(META_CHAIN_CATCH);
        dispatchStep(manager, steps, stepsJson, nextIndex, defaultConn, defaultQueue, catchHandler, Duration.ZERO);

    }

    public static void notifyCatchOnFailure(QueueManager manager, Job job, Throwable exception) {

        String catchHandler = job.getPayload().getMetadata().get(META_CHAIN_CATCH);

        if (catchHandler == null || catchHandler.isBlank()) {
            return;
        }

        String conn = job.getPayload().getMetadata().get(META_CHAIN_CONNECTION);
        String queue = job.getPayload().getMetadata().get(META_CHAIN_QUEUE);
        String msg = exception == null ? "" : String.valueOf(exception.getMessage());
        manager.dispatcher()
                .dispatch(catchHandler, msg)
                .onConnection(conn)
                .onQueue(queue)
                .metadata("failedJobId", job.getJobId())
                .metadata("failedHandler", job.getPayload().getHandler())
                .send();

    }

    private static DispatchResult dispatchStep(QueueManager manager,
                                       List<ChainStep> steps,
                                       String stepsJson,
                                       int index,
                                       String defaultConn,
                                       String defaultQueue,
                                       String catchHandler,
                                       Duration delay) {

        ChainStep step = steps.get(index);
        String conn = step.connection() != null && !step.connection().isBlank() ? step.connection() : defaultConn;
        String queue = step.queue() != null && !step.queue().isBlank() ? step.queue() : defaultQueue;

        QueueDispatcher.PendingDispatch pending = manager.dispatcher()
                .dispatch(step.handler(), step.data())
                .onConnection(conn)
                .onQueue(queue)
                .delay(delay)
                .metadata(META_CHAIN_STEPS, stepsJson)
                .metadata(META_CHAIN_INDEX, String.valueOf(index));

        if (defaultConn != null && !defaultConn.isBlank()) {
            pending.metadata(META_CHAIN_CONNECTION, defaultConn);
        }

        if (defaultQueue != null && !defaultQueue.isBlank()) {
            pending.metadata(META_CHAIN_QUEUE, defaultQueue);
        }

        if (catchHandler != null && !catchHandler.isBlank()) {
            pending.metadata(META_CHAIN_CATCH, catchHandler);
        }

        return pending.send();

    }

    private static int parseIndex(String value) {

        try {
            return value == null ? 0 : Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return 0;
        }

    }

    private static String serializeSteps(List<ChainStep> steps, JobSerializer serializer) {

        if (serializer instanceof JacksonJobSerializer jackson) {
            try {
                return jackson.getObjectMapper().writeValueAsString(steps);
            } catch (Exception e) {
                throw new QueueException("Failed to serialize JobChain steps", e);
            }
        }

        return serializer.serializeData(steps);

    }

    private static List<ChainStep> deserializeSteps(String json, JobSerializer serializer) {

        if (serializer instanceof JacksonJobSerializer jackson) {
            try {

                ChainStep[] arr = jackson.getObjectMapper().readValue(json, ChainStep[].class);
                return List.of(arr);

            } catch (Exception e) {
                throw new QueueException("Failed to deserialize JobChain steps", e);
            }
        }

        return List.of(serializer.deserializeData(json, ChainStep[].class));

    }
}
