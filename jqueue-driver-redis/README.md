# jqueue-driver-redis

Redis 队列驱动，支持 **`lua`**（默认，复刻 Laravel `List + ZSet + Lua`）和 **`stream`**（Redis Streams `XADD / XGROUP / XREADGROUP / XACK` + 延迟队列迁移）两种可选模式，同时提供 `RedisJobLockProvider` 分布式锁。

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

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `mode` | `lua` | `lua`（List + ZSet + Lua）或 `stream`（Redis Streams） |
| `prefix` | `jqueue:` | Key 前缀 |
| `host` / `port` / `password` / `database` | `localhost:6379` / db `0` | 无外部连接时的 JedisPool 直连兜底 |
| `maxTotal` / `timeoutMillis` | `16` / `2000` | JedisPool 连接池参数 |
| `consumerGroup` | `jqueue-group` | `stream` 模式消费组名称 |
| `consumerName` | 随机 UUID | `stream` 模式消费者名称 |
| `blockMillis` | `100` | `stream` 模式 `XREADGROUP` 阻塞等待毫秒数 |
| `deleteOnAck` | `true` | `stream` 模式 ACK 后是否同步 `XDEL` |
| `redisAdapter` / `jedisPool` / `jedis` | - | 直接传入外部客户端/连接池 |

## 纯 Java 基本用法

```java
try (QueueManager manager = new QueueManager()) {
    manager.registerProvider(new RedisQueueServiceProvider());
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("redis", "redis")
            .option("mode", "stream") // 或 "lua"
            .option("host", "localhost")
            .option("port", 6379)
            .option("prefix", "myapp:")
            .build());

    manager.dispatcher().dispatch("send-email", "hi")
            .onConnection("redis")
            .delay(Duration.ofSeconds(5))
            .send();
}
```

## Spring Boot 自动复用

```yaml
jqueue:
  connections:
    redis-lua:
      driver: redis
      options:
        mode: lua
        prefix: "jqueue:"
    redis-stream:
      driver: redis
      options:
        mode: stream
        prefix: "jqueue:"
        consumerGroup: my-service
```

存在 Spring Data Redis `RedisConnectionFactory` Bean 时（无论底层是 **Lettuce** 还是 **Jedis**），自动通过 `SpringRedisClientAdapter` 复用现有连接池，无需重复建池。

## 分布式锁

```java
manager.setJobLockProvider(new RedisJobLockProvider(clientAdapter, "jqueue:lock:"));
```
