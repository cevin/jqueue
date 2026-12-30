# jqueue-driver-kafka

基于 `org.apache.kafka:kafka-clients` 的纯 Java Apache Kafka 队列驱动，支持手动 offset 提交、消息头重试计数（`x-jqueue-attempts`），并通过可插拔的 **`DelayedJobStore`** 适配器显式指定延迟任务存储（如 `RedisDelayedJobStore`、`DatabaseDelayedJobStore`、`InMemoryDelayedJobStore` 或自定义实现）。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-kafka</artifactId>
    <version>0.1.0</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-kafka:0.1.0")
```

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `bootstrapServers` | `localhost:9092` | Kafka 集群地址 |
| `groupId` | `jqueue-consumer-group` | 消费者组 |
| `autoOffsetReset` | `earliest` | 起始 offset 策略 |
| `acks` | `all` | 生产者 ACK 级别 |
| `compressionType` | 客户端默认 | 压缩算法（如 `lz4`、`snappy`、`zstd`） |
| `maxPollRecords` | `10` | 单次 `poll` 最大记录数 |
| `partitionMode` | `serial` | 同一分区的执行模式，支持 `serial` 和 `parallel` |
| `maxInFlightPerPartition` | `32` | 并行模式下每个分区已交给 Worker 但尚未提交的记录上限，取正整数。串行模式固定为 1 |
| `pollTimeoutMillis` | `200` | `poll` 超时毫秒数 |
| `securityProtocol` / `saslMechanism` / `saslJaasConfig` | - | 安全认证配置 |
| `delayedStore` | - | 显式传入 `DelayedJobStore` 实例（延迟任务必填） |
| `delayedStoreClass` | - | 显式传入 `DelayedJobStore` 实现类全名 |
| `requireDelayedStore` | `false` | 设为 `true` 时，启动期未配置 `DelayedJobStore` 会直接抛出 `QueueException` 阻止启动 |
| `delayPollIntervalMillis` | `1000` | 扫描到期延迟任务并转发回 Kafka 的间隔毫秒数 |
| `delayPollBatchSize` | `100` | 单批最多转发的到期延迟任务数 |
| `producer` / `consumer` | - | 成对传入外部 `Producer<String, String>` 与 Kafka 的 `Consumer<String, String>`，例如 `KafkaConsumer` |

## 分区并发与提交顺序

同一消费组的多个实例由 Kafka 分配分区。每个实例仅在本地维护自己负责的分区的双端队列。消费者退出时，新持有者从已提交的位置接管。不同消费组各自消费，同一组内的并行度受分区数和分区内模式共同影响。

默认的 `serial` 适用于需要按分区顺序执行的任务。每个分区同一时间处理一条消息，不同分区可同时执行。例如 4 个分区配置 8 个消费线程时，该连接最多同时处理这 4 个分区中的 4 条消息。重试会重新投递，顺序保证针对原分区中的读取顺序。

任务相互独立时可选择 `parallel`。以下配置允许 8 个消费线程执行任务，每个分区最多有 4 条已交付且未提交的记录。

```yaml
jqueue:
  connections:
    events:
      driver: kafka
      options:
        bootstrapServers: localhost:9092
        groupId: events-workers
        partitionMode: parallel
        maxInFlightPerPartition: 4
      queues:
        events-topic:
          concurrency: 8
```

两种模式均按分区维护实际拉取顺序。假设依次读到 offset 10、15、20，15 先完成时等待 10，10 完成后提交 16。前面的任务长时间未完成时，后续已完成但未提交的消息也占用上限。驱动会暂停继续拉取该分区，等提交成功后再恢复。

提交异常时，驱动在后续拉取时重试提交。分区被撤销后，该分区的缓存和旧任务的确认凭证随之失效。进程重启或分区重新分配时，已执行但未提交的任务可能再次投递，业务应按任务 ID 幂等处理。

每个队列连接独占一个 Consumer。外部 Consumer 请设置 `enable.auto.commit=false`，并让 JQueue 管理订阅、拉取和提交。Worker 调用 `pop` 时驱动执行轮询，所有线程忙于长任务时应为 `max.poll.interval.ms` 留出足够时间。外部客户端可在构建 Consumer 时配置这个值。

本地集成测试会在 `127.0.0.1:9092` 创建随机命名的测试主题并在结束时删除，验证消费者重启后的读取位置。

```bash
mvn -pl jqueue-driver-kafka -am -Dtest=KafkaPartitionIT -Dsurefire.failIfNoSpecifiedTests=false test
```

## 纯 Java 基本用法（搭配 Redis / DB 延迟存储）

```java
DelayedJobStore delayedStore = new RedisDelayedJobStore(jedisPool); // 或 DatabaseDelayedJobStore(dataSource)

try (QueueManager manager = new QueueManager()) {
    manager.setDelayedJobStore(delayedStore);
    manager.registerProvider(new KafkaQueueServiceProvider());
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("kafka", "kafka")
            .defaultQueue("orders-topic")
            .option("bootstrapServers", "localhost:9092")
            .option("groupId", "order-workers")
            .option("partitionMode", "serial")
            .option("delayPollIntervalMillis", 1000)
            .option("delayPollBatchSize", 100)
            .build());

    manager.dispatcher().dispatch("order-created", "1001")
            .onConnection("kafka")
            .onQueue("orders-topic")
            .delay(Duration.ofSeconds(30))
            .send();
}
```

## Spring Boot / Solon 自动复用

若容器内存在 `Producer<String, String>`、`Consumer<String, String>` 或 `DelayedJobStore` Bean，Starter 会自动复用。

## 延迟转发机制说明

- 调用 `later(...)` 时，若未显式配置 `delayedStore`（含 `delayedStoreClass` / 全局 Bean），会返回 `DispatchResult.failed(...)` 并附带 `QueueException`。
- Worker 每次拉取任务时，若距上次扫描超过 `delayPollIntervalMillis`，会自动从 `DelayedJobStore.claimDue(...)` 原子认领到期任务并转发回 Kafka 主 Topic。
- 若转发 Kafka 临时失败，任务会自动回写回 `DelayedJobStore` 并通过 `QueueManager.emitLog`（`Category.DELAY_FORWARD_ERROR`）上报。
