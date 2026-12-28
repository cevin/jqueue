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
| `pollTimeoutMillis` | `200` | `poll` 超时毫秒数 |
| `securityProtocol` / `saslMechanism` / `saslJaasConfig` | - | 安全认证配置 |
| `delayedStore` | - | 显式传入 `DelayedJobStore` 实例（延迟任务必填） |
| `delayedStoreClass` | - | 显式传入 `DelayedJobStore` 实现类全名 |
| `requireDelayedStore` | `false` | 设为 `true` 时，启动期未配置 `DelayedJobStore` 会直接抛出 `QueueException` 阻止启动 |
| `delayPollIntervalMillis` | `1000` | 扫描到期延迟任务并转发回 Kafka 的间隔毫秒数 |
| `delayPollBatchSize` | `100` | 单批最多转发的到期延迟任务数 |
| `producer` / `consumer` | - | 直接传入外部 `KafkaProducer<String, String>` 与 `KafkaConsumer<String, String>` |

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

若容器内存在 `KafkaProducer<String, String>`、`KafkaConsumer<String, String>` 或 `DelayedJobStore` Bean，Starter 会自动复用。

## 延迟转发机制说明

- 调用 `later(...)` 时，若未显式配置 `delayedStore`（含 `delayedStoreClass` / 全局 Bean），会返回 `DispatchResult.failed(...)` 并附带 `QueueException`。
- Worker 每次拉取任务时，若距上次扫描超过 `delayPollIntervalMillis`，会自动从 `DelayedJobStore.claimDue(...)` 原子认领到期任务并转发回 Kafka 主 Topic。
- 若转发 Kafka 临时失败，任务会自动回写回 `DelayedJobStore` 并通过 `QueueManager.emitLog`（`Category.DELAY_FORWARD_ERROR`）上报。
