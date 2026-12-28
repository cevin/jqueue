# jqueue-driver-redis-lua

复刻 Laravel `List + ZSet + Lua` 原子脚本的独立 Redis 队列驱动（`driver: redis-lua`）。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-redis-lua</artifactId>
    <version>0.1.0</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-redis-lua:0.1.0")
```

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `prefix` | `jqueue:` | Key 前缀 |
| `migrateIntervalMillis` | `0` | 到期延迟/超时任务扫描迁移节流间隔（毫秒，`0` 表示每次拉取都检查） |
| `host` / `port` / `password` / `database` | `localhost:6379` / db `0` | 无外部连接时的 JedisPool 直连兜底 |
| `maxTotal` / `timeoutMillis` | `16` / `2000` | JedisPool 连接池参数 |
| `redisAdapter` / `jedisPool` / `jedis` | - | 直接传入外部客户端/连接池 |

## 纯 Java 基本用法

```java
try (QueueManager manager = new QueueManager()) {
    manager.registerProvider(new RedisLuaQueueServiceProvider());
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("lua", "redis-lua")
            .option("host", "localhost")
            .option("port", 6379)
            .option("prefix", "myapp:")
            .option("migrateIntervalMillis", 1000)
            .build());

    manager.dispatcher().dispatch("send-email", "hi")
            .onConnection("lua")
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
```

存在 Spring Data Redis `RedisConnectionFactory` Bean 时（无论底层是 Lettuce 还是 Jedis），自动通过 `SpringRedisClientAdapter` 复用现有连接池。
