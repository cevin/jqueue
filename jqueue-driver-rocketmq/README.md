# jqueue-driver-rocketmq

基于 `org.apache.rocketmq:rocketmq-client` 的纯 Java Apache RocketMQ 队列驱动，自动将 JQueue 队列名映射到 RocketMQ Topic（支持 Tag），并将延迟时长自动映射到 18 级延迟级别。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-rocketmq</artifactId>
    <version>0.0.1</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-rocketmq:0.0.1")
```

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `namesrvAddr` | `127.0.0.1:9876` | NameServer 地址 |
| `namespace` | - | RocketMQ 命名空间 |
| `producerGroup` | `jqueue-producer-group` | 生产者组 |
| `consumerGroup` | `jqueue-consumer-group` | 消费者组 |
| `instanceName` / `unitName` | - | 实例名 / 单元名 |
| `vipChannelEnabled` | 客户端默认 | 是否开启 VIP 通道 |
| `sendMsgTimeoutMillis` | 客户端默认 | 发送超时毫秒数 |
| `retryTimesWhenSendFailed` | 客户端默认 | 同步发送重试次数 |
| `retryTimesWhenSendAsyncFailed` | 客户端默认 | 异步发送重试次数 |
| `maxMessageSize` | 客户端默认 | 单条消息最大字节数 |
| `tag` | `*` | 订阅/发送 Tag |
| `pollTimeoutMillis` | `200` | 拉取超时毫秒数 |
| `pullBatchSize` | `10` | `DefaultLitePullConsumer` 单批拉取大小 |
| `consumerPullThreadNums` | 客户端默认 | `DefaultLitePullConsumer` 拉取线程数 |
| `producer` / `consumer` | - | 直接传入外部 `DefaultMQProducer` 与 `DefaultLitePullConsumer` |

## 纯 Java 基本用法

```java
try (QueueManager manager = new QueueManager()) {
    manager.registerProvider(new RocketMqQueueServiceProvider());
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("rocket", "rocketmq")
            .option("namesrvAddr", "127.0.0.1:9876")
            .option("tag", "order")
            .option("pullBatchSize", 32)
            .build());

    // 如需读取驱动专属参数或调用专属方法，可用 unwrap 安全解包
    RocketMqQueue rq = manager.connection("rocket").unwrap(RocketMqQueue.class);
    System.out.println("pullBatchSize=" + rq.getPullBatchSize());

    manager.dispatcher().dispatch("order-created", "1001")
            .onConnection("rocket")
            .onQueue("orders-topic")
            .delay(Duration.ofSeconds(10))
            .send();
}
```

## Spring Boot / Solon 自动复用

若容器内同时存在 `DefaultMQProducer` 和 `DefaultLitePullConsumer` Bean，Starter 会自动复用而不重复启动客户端。

## 延迟级别映射

`RocketMqQueue.resolveDelayLevel(Duration)` 会自动向上取整映射到 RocketMQ 18 级延迟：`1s, 5s, 10s, 30s, 1m, 2m, 3m, 4m, 5m, 6m, 7m, 8m, 9m, 10m, 20m, 30m, 1h, 2h`。
