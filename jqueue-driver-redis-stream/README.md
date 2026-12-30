# jqueue-driver-redis-stream

基于 Redis Streams（`XADD / XGROUP / XREADGROUP / XACK`）+ 延迟 ZSet 的独立 Redis 队列驱动（`driver: redis-stream`）。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-redis-stream</artifactId>
    <version>0.1.0</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-redis-stream:0.1.0")
```

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `prefix` | `jqueue:` | Key 前缀 |
| `migrateIntervalMillis` | `0` | 到期延迟任务扫描迁移节流间隔（毫秒，`0` 表示每次拉取都检查） |
| `consumerGroup` | `jqueue-group` | 消费组名称 |
| `consumerName` | 随机 UUID | 消费者名称 |
| `blockMillis` | `100` | `XREADGROUP` 阻塞拉取等待毫秒数 |
| `deleteOnAck` | `true` | ACK 后是否同步 `XDEL` |
| `host` / `port` / `password` / `database` | `localhost:6379` / db `0` | 无外部连接时的 JedisPool 直连兜底 |
| `maxTotal` / `timeoutMillis` | `16` / `2000` | JedisPool 连接池参数 |
| `redisAdapter` / `jedisPool` / `jedis` | - | 直接传入外部客户端/连接池 |

## 重试与确认

每个队列使用独立的 Stream 和延迟集合。例如前缀 `app:` 和队列 `orders` 对应 `app:orders:stream` 与 `app:orders:delayed`。在同一 Redis 库中部署多个连接或混用 Redis Lua 与 Stream 时，为独立业务配置不同前缀，避免同名队列共用延迟集合。

每个队列独立计算迁移间隔。重新入队时，驱动将累计消费次数保存到 `_jqueue_redis_stream_attempts` 元数据中。下一次消费将历史次数与当前 Stream 消息的投递次数相加，超时接管也会增加次数。

确认和重试通过 Lua 校验消费组、消息 ID、消费者和本次投递次数。重试先写入新消息或延迟集合，成功后才确认原消息。使用 Redis Cluster 时，可将 `prefix` 设为 `{orders}:`，使同一脚本访问的 Stream 和延迟集合位于同一槽位。

本地 Redis 集成测试使用 `127.0.0.1:6379`，每次运行创建独立的键前缀。

```bash
mvn -pl jqueue-driver-redis-stream -am -Dtest=RedisStreamQueueIT -Dsurefire.failIfNoSpecifiedTests=false test
```

## 纯 Java 基本用法

```java
try (QueueManager manager = new QueueManager()) {
    manager.registerProvider(new RedisStreamQueueServiceProvider());
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("stream", "redis-stream")
            .option("host", "localhost")
            .option("port", 6379)
            .option("prefix", "myapp:")
            .option("consumerGroup", "order-service")
            .option("blockMillis", 200)
            .option("migrateIntervalMillis", 1000)
            .build());

    manager.dispatcher().dispatch("send-email", "hi")
            .onConnection("stream")
            .delay(Duration.ofSeconds(5))
            .send();
}
```

## Spring Boot 自动复用

```yaml
jqueue:
  connections:
    redis-stream:
      driver: redis-stream
      options:
        prefix: "jqueue:"
        consumerGroup: my-service
        blockMillis: 100
        migrateIntervalMillis: 1000
```

存在 Spring Data Redis `RedisConnectionFactory` Bean 时（无论底层是 Lettuce 还是 Jedis），自动通过 `SpringRedisClientAdapter` 复用现有连接池。
