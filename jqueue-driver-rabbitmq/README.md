# jqueue-driver-rabbitmq

基于 `com.rabbitmq:amqp-client` 的纯 Java RabbitMQ 队列驱动，默认使用 **DLX + 消息 TTL 延迟队列（`{queue}.delay`）**，免装插件即可支持延迟任务、手动 ACK 与重试计数（`x-jqueue-attempts`）。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-rabbitmq</artifactId>
    <version>0.1.0</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-rabbitmq:0.1.0")
```

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `uri` | - | AMQP URI（如 `amqps://user:pass@host:5671/vhost`），设置后优先使用 |
| `host` / `port` | `localhost` / `5672` | Broker 地址 |
| `username` / `password` | `guest` / `guest` | 认证凭据 |
| `virtualHost` | `/` | Virtual Host |
| `ssl` | `false` | 是否启用 TLS/SSL 协议 |
| `connectionTimeoutMillis` | 客户端默认 | TCP 连接超时毫秒数 |
| `handshakeTimeoutMillis` | 客户端默认 | AMQP 握手超时毫秒数 |
| `requestedHeartbeatSeconds` | 客户端默认 | 心跳间隔秒数 |
| `automaticRecoveryEnabled` | `true` | 是否开启断线自动恢复 |
| `networkRecoveryIntervalMillis` | 客户端默认 | 自动重连间隔毫秒数 |
| `autoDeclare` | `true` | 是否自动声明队列与 `.delay` 死信队列 |
| `delayQueueSuffix` | `.delay` | 延迟队列后缀 |
| `connection` | - | 直接传入已建立的 `com.rabbitmq.client.Connection` |

## 纯 Java 基本用法

```java
try (QueueManager manager = new QueueManager()) {
    manager.registerProvider(new RabbitMqQueueServiceProvider());
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("rabbit", "rabbitmq")
            .option("host", "localhost")
            .option("port", 5672)
            .build());

    manager.dispatcher().dispatch("task", "payload")
            .onConnection("rabbit")
            .onQueue("jobs")
            .delay(Duration.ofSeconds(10))
            .send();
}
```

## Spring Boot / Solon 自动复用

```yaml
jqueue:
  connections:
    rabbit:
      driver: rabbitmq
      options:
        host: localhost
        port: 5672
        username: guest
        password: guest
```

若容器内已有 `Connection`（或 Spring 中的 `ConnectionFactory`）Bean，Starter 会自动复用。

## 注意事项

默认 DLX + per-message TTL 方案无需安装额外插件，但在同一个 `.delay` 队列中可能出现**队头阻塞**（先入队的长延迟任务会阻塞后面的短延迟任务）。若业务需要严格乱序精准延迟，建议按延迟档位拆队列，或通过继承 `RabbitMqQueue` 对接 `rabbitmq_delayed_message_exchange` 插件。
