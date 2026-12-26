# jqueue-driver-redis

提供两个独立的 Redis 队列驱动：
- **`redis-lua`**：复刻 Laravel `List + ZSet + Lua` 原子脚本驱动
- **`redis-stream`**：基于 Redis Streams（`XADD / XGROUP / XREADGROUP / XACK`）+ 延迟 ZSet 驱动

同时提供 `RedisJobLockProvider` 分布式锁和 `RedisDelayedJobStore`（供 Kafka 等驱动作为可插拔延迟存储）。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-redis</artifactId>
    <version>0.0.1</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-redis:0.0.1")
```

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 适用驱动 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `prefix` | 两者通用 | `jqueue:` | Key 前缀 |
| `migrateIntervalMillis` | 两者通用 | `0` | 到期延迟/超时任务扫描迁移节流间隔（毫秒，`0` 表示每次拉取都检查） |
| `host` / `port` / `password` / `database` | 两者通用 | `localhost:6379` / db `0` | 无外部连接时的 JedisPool 直连兜底 |
| `maxTotal` / `timeoutMillis` | 两者通用 | `16` / `2000` | JedisPool 连接池参数 |
| `redisAdapter` / `jedisPool` / `jedis` | 两者通用 | - | 直接传入外部客户端/连接池 |
| `consumerGroup` | `redis-stream` | `jqueue-group` | 消费组名称 |
| `consumerName` | `redis-stream` | 随机 UUID | 消费者名称 |
| `blockMillis` | `redis-stream` | `100` | `XREADGROUP` 阻塞拉取等待毫秒数 |
| `deleteOnAck` | `redis-stream` | `true` | ACK 后是否同步 `XDEL` |

## 纯 Java 基本用法

```java
try (QueueManager manager = new QueueManager()) {
    manager.registerProvider(new RedisLuaQueueServiceProvider());
    manager.registerProvider(new RedisStreamQueueServiceProvider());
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("lua", "redis-lua")
            .option("host", "localhost")
            .option("port", 6379)
            .option("prefix", "myapp:")
            .option("migrateIntervalMillis", 1000)
            .build());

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
    redis-lua:
      driver: redis-lua
      options:
        prefix: "jqueue:"
        migrateIntervalMillis: 1000
    redis-stream:
      driver: redis-stream
      options:
        prefix: "jqueue:"
        consumerGroup: my-service
        blockMillis: 100
        migrateIntervalMillis: 1000
```

存在 Spring Data Redis `RedisConnectionFactory` Bean 时（无论底层是 **Lettuce** 还是 **Jedis**），自动通过 `SpringRedisClientAdapter` 复用现有连接池，无需重复建池。

## 分布式锁与延迟任务存储

```java
manager.setJobLockProvider(new RedisJobLockProvider(clientAdapter, "jqueue:lock:"));
manager.setDelayedJobStore(new RedisDelayedJobStore(clientAdapter, "jqueue:delayed:"));
```
