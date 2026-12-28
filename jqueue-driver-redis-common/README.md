# jqueue-driver-redis-common

`jqueue-driver-redis-lua` 与 `jqueue-driver-redis-stream` 共用的 Redis 基础模块，包含：
- `RedisClientAdapter` / `JedisClientAdapter`（统一适配 Jedis 与 Spring Data Redis Lettuce/Jedis）
- `AbstractRedisConnector` / `AbstractRedisQueue` / `RedisLuaScripts` / `RedisMode`
- `RedisJobLockProvider`（基于 `SET NX PX` 的分布式唯一锁）
- `RedisDelayedJobStore`（基于 ZSet + Lua `CLAIM_DUE_DELAYED` 的延迟任务存储，秒级时间戳，供 Kafka 等驱动显式配置）

## 引入依赖（Maven / Gradle）

> 引入 `jqueue-driver-redis-lua` 或 `jqueue-driver-redis-stream` 时会自动传递引入本模块；仅在单独使用 `RedisJobLockProvider` / `RedisDelayedJobStore` 时需显式声明。

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-redis-common</artifactId>
    <version>0.1.0</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-redis-common:0.1.0")
```

## 分布式锁与延迟任务存储

```java
manager.setJobLockProvider(new RedisJobLockProvider(clientAdapter, "jqueue:lock:"));
manager.setDelayedJobStore(new RedisDelayedJobStore(clientAdapter, "jqueue:delayed:"));
```

> 说明：`redis-lua` / `redis-stream` 驱动内部延迟 ZSet 使用**毫秒**时间戳；`RedisDelayedJobStore` 使用**秒级**时间戳，请勿与驱动自身队列 Key 前缀混用。
