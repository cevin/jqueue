# JQueue

仿照 **Laravel `Illuminate\Queue`** 设计的 Java 多驱动队列框架，主包名 `io.github.cevin.jqueue`，Maven `groupId` 为 `io.github.cevin`。

## 特性一览

- **纯 Java 17 核心库**：`jqueue-core` 及全部驱动模块零框架依赖，发布产物同时兼容 Maven 与 Gradle。
- **可插拔延迟任务存储（`DelayedJobStore`）**：提供统一接口与 `InMemoryDelayedJobStore`、`RedisDelayedJobStore`、`DatabaseDelayedJobStore` 三套实现，支持 `kafka` 等驱动显式配置延迟存储并按 `delayPollIntervalMillis` / `delayPollBatchSize` 周期转发；`redis-lua` / `redis-stream` 支持 `migrateIntervalMillis` 节流扫描与 `blockMillis` 阻塞拉取。
- **多框架 Starter**：提供 `jqueue-spring-boot3-starter`（3.x）、`jqueue-spring-boot4-starter`（4.x）和 `jqueue-solon-starter`（Solon 3.x），自动复用容器已有连接对象（`DataSource`、`RedisConnectionFactory`、`Connection`、`DefaultMQProducer`/`DefaultLitePullConsumer`、`SqsClient`、Kafka `Producer`/`Consumer`、`DelayedJobStore`）。
- **11 种驱动开箱即用**：`sync`、`memory`、`database`、`redis-lua`、`redis-stream`、`rabbitmq`、`rocketmq`、`sqs`（内置零 SDK SigV4 客户端 + 可选 AWS SDK v2）、`cloudflare`（Cloudflare Queues REST v4）、`aliyun-mns`（零 SDK HMAC-SHA1 客户端）、`kafka`（Apache Kafka + 可插拔 `DelayedJobStore`）。
- **统一可插拔 HTTP 契约**：`HttpTransport`（默认零依赖 JDK 17 `HttpClient`），可通过 YAML、Spring/Solon Bean 或编程式替换为 OkHttp / Apache HttpClient 等自定义实现。
- **三种消费风格**：支持 `JQueueJob` 自包含任务（`dispatcher.dispatch(new SendEmailJob(...))`，免手动注册）、`QueueConsumer<T>` 接口与 `@QueueListener` 方法注解。
- **任务级自主生命周期钩子与中间件**：`onBefore`、`onSuccess`、`onException`（可自主忽略/立即失败/自定义延迟重试）、`onFail`、`onFailed`、`shouldRetry`、`backoffSchedule` / `retryBackoff`、`retryUntil`，以及全局/任务级 `JobMiddleware` 管道。
- **全链路回调拦截与优雅停机**：`QueueEvent`（含连接名、队列名、任务 ID、处理器名、数据类型、payload、重试次数、耗时、元数据、`traceId`、异常）+ `QueueInterceptor`（覆盖准备入队/已入队/拉取/开始/成功/异常/重试/失败/Worker 启停及错误），支持 Worker 防崩溃异常隔离、JVM ShutdownHook 与容器优雅排空。
- **分布式 `traceId` 透传**：基于 SLF4J `MDC`，入队自动捕获、消费自动还原并清理，日志默认带 `[traceId=...]`。
- **事务提交后投递（`afterCommit`）**：Spring Boot 自动接入 `TransactionSynchronizationManager`，纯 Java 可自定义 `DispatchTransactionSupport`。
- **唯一任务锁与防并发重叠**：`JobLockProvider`（含 `isConflict` / `acquire` / `release`），内置 JVM 内存、Redis（`SET NX PX`）、数据库（`jqueue_locks`）三套实现；内置 `WithoutOverlappingMiddleware`。
- **轻量任务链与批处理**：`JobChain`（顺序编排 + `onCatch`）与 `JobBatch`（进度追踪 + `then` / `onCatch` / `onFinally`）。
- **监控与运维接口（`QueueAdmin`）**：连接/消费者/队列深度查询、Worker 快照与暂停/恢复/停止、失败任务查询/重投/删除/清空、批处理查询与取消。
- **数据库驱动（`DatabaseJobStore`）**：支持 MySQL 5.7/8.x、MariaDB、PostgreSQL、H2 等 JDBC 数据库，统一使用秒级 Unix 时间戳；提供 `DatabaseJobStore` 接口方便接入 MyBatis / JPA / jOOQ。
- **AOT / GraalVM Native Image 友好**：`jqueue-core` 内置 `META-INF/native-image` 反射与 SPI 资源元数据；Spring Boot 3/4 Starter 注册 `JQueueRuntimeHintsRegistrar` 与 `JQueueBeanFactoryAotProcessor`，构建期自动登记 `@QueueListener` 方法、payload 类型及 `QueueConsumer<T>` 泛型绑定 hint。
- **4 种自定义驱动接入与可继承扩展**：支持 Java SPI、YAML `jqueue.drivers.*`、Spring/Solon Bean（`QueueServiceProvider` / `NamedQueueConnector`）、编程式 `extend()`；支持 `Queue.unwrap(Class<T>)` 访问驱动专属方法；核心基类提供 `protected` 模板方法钩子。

## 模块结构

| 模块 | 说明 |
| --- | --- |
| `jqueue-core` | 纯 Java 核心抽象、调度器、Worker、服务提供者机制，内置 `sync` 与 `memory` 驱动 |
| `jqueue-driver-database` | 数据库驱动（支持 MySQL、PostgreSQL、H2 等 JDBC 数据库，秒级 Unix 时间戳，提供 `DatabaseJobStore` 接口与 `JdbcDatabaseJobStore` 实现） |
| `jqueue-driver-redis-common` | Redis 共享适配器（`RedisClientAdapter` / `JedisClientAdapter`）、Lua 脚本、`RedisJobLockProvider`、`RedisDelayedJobStore` |
| `jqueue-driver-redis-lua` | Redis Lua 驱动（`driver: redis-lua`，复刻 Laravel `List + ZSet + Lua`） |
| `jqueue-driver-redis-stream` | Redis Streams 驱动（`driver: redis-stream`，基于 `XADD / XGROUP / XREADGROUP / XACK`） |
| `jqueue-driver-rabbitmq` | RabbitMQ 驱动（支持 DLX + TTL 延迟队列、手动 ACK 与重试计数） |
| `jqueue-driver-rocketmq` | Apache RocketMQ 驱动（支持延迟级别映射） |
| `jqueue-driver-sqs` | AWS SQS 驱动（内置零依赖 `SimpleSqsHttpClient` + 原生 SigV4 签名，可选复用 AWS SDK v2 `SqsClient`） |
| `jqueue-driver-cloudflare` | Cloudflare Queues 驱动（纯 JDK 17 HttpClient，零额外依赖） |
| `jqueue-driver-aliyun-mns` | 阿里云 MNS 驱动（纯 JDK 17 `HttpTransport` + 原生 `HMAC-SHA1` 签名，零额外 SDK 依赖） |
| `jqueue-driver-kafka` | Apache Kafka 驱动（手动 offset 提交、`x-jqueue-attempts` 重试头、显式 `DelayedJobStore` 延迟转发） |
| `jqueue-spring-common` | Boot 3 / Boot 4 共用的 Spring 集成核心（`@QueueListener`、`JQueueProperties`、自动装配、`SpringRedisClientAdapter`） |
| `jqueue-spring-boot3-starter` | Spring Boot 3.x Starter（自动复用 Spring `DataSource` 与 `RedisConnectionFactory`） |
| `jqueue-spring-boot4-starter` | Spring Boot 4.x Starter（自动复用 Spring `DataSource` 与 `RedisConnectionFactory`） |
| `jqueue-solon-starter` | Solon 3.x 插件 Starter（自动发现 `QueueConsumer` / `@QueueListener`、复用 `DataSource`、优雅停机） |
| `jqueue-example` | 可运行示例模块（含纯 Java 与 Spring Boot 3 + H2/Memory 端到端示例） |

## Maven 与 Gradle 兼容性

本仓库使用标准 Maven 多模块构建。发布到仓库（或执行 `mvn install` 到本地 `~/.m2`）后，**Maven 和 Gradle 使用者可以直接引用完全相同的产物**：

**从 GitHub Packages 拉取**（需准备带 `read:packages` 权限的 GitHub Token）：
- Maven `settings.xml`：
  ```xml
  <servers>
    <server>
      <id>github</id>
      <username>你的GitHub用户名</username>
      <password>你的GITHUB_TOKEN</password> <!-- 需要 Personal Access Token，且具有 read:packages 权限 -->
    </server>
  </servers>
  ```
- Maven `pom.xml`：
  ```xml
  <repositories>
    <repository>
      <id>github</id>
      <url>https://maven.pkg.github.com/cevin/jqueue</url>
    </repository>
  </repositories>
  ```
- Gradle `build.gradle.kts`：
  ```kotlin
  repositories {
      maven {
          url = uri("https://maven.pkg.github.com/cevin/jqueue")
          credentials {
              username = providers.gradleProperty("gpr.user").orElse(System.getenv("GITHUB_ACTOR")).orNull
              password = providers.gradleProperty("gpr.key").orElse(System.getenv("GITHUB_TOKEN")).orNull
          }
      }
      mavenCentral()
  }
  ```

**触发自动发布**：推送 `v*` 标签（例如 `git tag v0.1.0 && git push origin v0.1.0`）或在 GitHub Actions 手动运行 `Publish to GitHub Packages`。

**Maven**
```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-spring-boot3-starter</artifactId> <!-- Boot 4 使用 jqueue-spring-boot4-starter -->
    <version>0.1.0</version>
</dependency>
<!-- 按需引入驱动（如 redis-lua / redis-stream / kafka 等） -->
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-redis-lua</artifactId>
    <version>0.1.0</version>
</dependency>
```

**Gradle (Kotlin DSL)**
```kotlin
dependencies {
    implementation("io.github.cevin:jqueue-spring-boot3-starter:0.1.0") // Boot 4 使用 jqueue-spring-boot4-starter
    // 按需引入驱动（如 redis-lua / redis-stream / kafka 等）
    implementation("io.github.cevin:jqueue-driver-redis-lua:0.1.0")
}
```

## Laravel 概念对照

| Laravel | JQueue |
| --- | --- |
| `QueueManager` | `io.github.cevin.jqueue.core.QueueManager` |
| `ConnectorInterface` | `io.github.cevin.jqueue.core.spi.QueueConnector` |
| `Contracts\Queue\Queue` | `io.github.cevin.jqueue.core.queue.Queue` / `AbstractQueue` |
| `Contracts\Queue\Job` | `io.github.cevin.jqueue.core.job.Job` / `AbstractJob` |
| `ShouldQueue` + `handle()` | `QueueConsumer<T>` / `@QueueListener` |
| `dispatch(...)` | `QueueDispatcher` |
| `Worker` | `QueueWorker` |
| `ServiceProvider` | `QueueServiceProvider` |
| `FailedJobProviderInterface` | `FailedJobProvider` |

## 各驱动基本使用方法

下面列出全部内置与外部驱动的最小接入方式，详细参数表与注意事项可点击对应模块文档：

| 驱动 | 模块文档 | 特点 / 适用场景 |
| --- | --- | --- |
| `sync` | 内置 `jqueue-core` | 同步直调，零依赖，适合本地开发与单测 |
| `memory` | 内置 `jqueue-core` | 进程内内存队列，支持延迟/重试，零依赖 |
| `database` | [jqueue-driver-database/README.md](./jqueue-driver-database/README.md) | 支持 MySQL / PostgreSQL / H2，秒级时间戳，`DatabaseJobStore` 可替换 |
| `redis-lua` | [jqueue-driver-redis-lua/README.md](./jqueue-driver-redis-lua/README.md) | 复刻 Laravel `List + ZSet + Lua` 原子脚本，支持 `migrateIntervalMillis` 扫描节流 |
| `redis-stream` | [jqueue-driver-redis-stream/README.md](./jqueue-driver-redis-stream/README.md) | 基于 Redis Streams（`XADD/XREADGROUP/XACK`），支持 `blockMillis` 与 `migrateIntervalMillis` |
| `rabbitmq` | [jqueue-driver-rabbitmq/README.md](./jqueue-driver-rabbitmq/README.md) | 免插件 DLX+TTL 延迟队列、手动 ACK |
| `rocketmq` | [jqueue-driver-rocketmq/README.md](./jqueue-driver-rocketmq/README.md) | Topic/Tag、18 级延迟映射、`pullBatchSize` |
| `sqs` | [jqueue-driver-sqs/README.md](./jqueue-driver-sqs/README.md) | 内置零 SDK SigV4 客户端 + 可选 AWS SDK v2 |
| `cloudflare` | [jqueue-driver-cloudflare/README.md](./jqueue-driver-cloudflare/README.md) | Cloudflare Queues REST v4，纯 JDK `HttpTransport` |
| `aliyun-mns` | [jqueue-driver-aliyun-mns/README.md](./jqueue-driver-aliyun-mns/README.md) | 阿里云 MNS，零 SDK HMAC-SHA1 + 可插拔 `HttpTransport` |
| `kafka` | [jqueue-driver-kafka/README.md](./jqueue-driver-kafka/README.md) | 分区内默认串行，可选并行，按分区拉取顺序提交 offset，支持可插拔 `DelayedJobStore` 延迟转发 |

### 最小代码示例（纯 Java）

```java
try (QueueManager manager = new QueueManager()) {
    // 1) sync / memory（内置，无需注册 Provider）
    manager.setDefaultConnection("memory");

    // 2) database（需提前自行建表；支持 DataSource / Connection / JdbcConnectionProvider / DatabaseJobStore）
    manager.registerProvider(new DatabaseQueueServiceProvider(dataSource, true));
    manager.addConnectionConfig(QueueConnectionConfig.builder("db", "database").defaultQueue("emails").build());

    // 3) redis-lua / redis-stream（两个独立驱动，可按需同时启用）
    manager.registerProvider(new RedisLuaQueueServiceProvider());
    manager.registerProvider(new RedisStreamQueueServiceProvider());
    manager.addConnectionConfig(QueueConnectionConfig.builder("redis-lua", "redis-lua")
            .option("host", "localhost").option("port", 6379)
            .option("migrateIntervalMillis", 1000).build());
    manager.addConnectionConfig(QueueConnectionConfig.builder("redis-stream", "redis-stream")
            .option("host", "localhost").option("port", 6379)
            .option("consumerGroup", "my-service").option("blockMillis", 200)
            .option("migrateIntervalMillis", 1000).build());

    // 4) rabbitmq（也可直接传入已有 Connection）
    manager.registerProvider(new RabbitMqQueueServiceProvider());
    manager.addConnectionConfig(QueueConnectionConfig.builder("rabbit", "rabbitmq")
            .option("host", "localhost").option("port", 5672).build());

    // 5) rocketmq（也可直接传入 DefaultMQProducer + DefaultLitePullConsumer）
    manager.registerProvider(new RocketMqQueueServiceProvider());
    manager.addConnectionConfig(QueueConnectionConfig.builder("rocket", "rocketmq")
            .option("namesrvAddr", "127.0.0.1:9876").option("pullBatchSize", 16).build());

    // 6) sqs（内置零 SDK SigV4 客户端；也可传入 AWS SDK SqsClient）
    manager.registerProvider(new SqsQueueServiceProvider());
    manager.addConnectionConfig(QueueConnectionConfig.builder("sqs", "sqs")
            .option("accessKey", "AKIA...").option("secretKey", "...")
            .option("region", "us-east-1").option("prefix", "https://sqs.us-east-1.amazonaws.com/123456789012").build());

    // 7) cloudflare（零额外依赖；支持自定义 HttpTransport）
    manager.registerProvider(new CloudflareQueueServiceProvider());
    manager.addConnectionConfig(QueueConnectionConfig.builder("cf", "cloudflare")
            .option("accountId", "acc-id").option("apiToken", "token").option("queueId", "qid").build());

    // 8) aliyun-mns（零额外依赖；支持自定义 HttpTransport / AliyunMnsClient）
    manager.registerProvider(new AliyunMnsQueueServiceProvider());
    manager.addConnectionConfig(QueueConnectionConfig.builder("mns", "aliyun-mns")
            .defaultQueue("emails")
            .option("endpoint", "https://123456.mns.cn-hangzhou.aliyuncs.com")
            .option("accessKeyId", "LTAI...")
            .option("accessKeySecret", "...")
            .option("waitSeconds", 10)
            .build());

    // 9) kafka（显式配置 DelayedJobStore 支持延迟任务）
    manager.setDelayedJobStore(new RedisDelayedJobStore(jedisPool)); // 或 DatabaseDelayedJobStore(dataSource)
    manager.registerProvider(new KafkaQueueServiceProvider());
    manager.addConnectionConfig(QueueConnectionConfig.builder("kafka", "kafka")
            .defaultQueue("orders-topic")
            .option("bootstrapServers", "localhost:9092")
            .option("groupId", "order-workers")
            .option("partitionMode", "serial") // 同一分区串行，独立任务可改为 parallel
            .option("maxInFlightPerPartition", 4) // 并行模式下每个分区的未提交任务上限
            .option("delayPollIntervalMillis", 1000)
            .option("delayPollBatchSize", 100)
            .build());

    manager.boot();

    // 统一注册消费者 & 投递任务
    manager.getConsumerRegistry().register("send-email", (payload, ctx) -> {
        System.out.println("Handling=" + payload + " traceId=" + ctx.getTraceId());
    });
    manager.dispatcher().dispatch("send-email", "hello")
            .onConnection("memory") // 改成 db / redis-lua / redis-stream / rabbit / rocket / sqs / cf / mns / kafka 即可无缝切换
            .delay(Duration.ofSeconds(5))
            .send(); // 或 sendOrException() 在失败时直接抛出异常
}
```

## Spring Boot 3 / 4 快速上手

[Worker 注册与启动](#2-worker-注册与启动) · [自动启动开关](#自动启动开关) · [手动启动指定队列](#手动启动指定队列) · [路由和重试](#3-按任务名路由和重试) · [消息结构](#5-默认消息结构jobpayload)

### 1. 简单配置（`application.yml`）

```yaml
jqueue:
  default-connection: redis-lua
  auto-start-workers: true
  worker:
    concurrency: 2
    sleep-millis: 200
    max-tries: 3
    backoff-seconds: 5
    exponential-backoff: true
    shutdown-timeout-seconds: 10
    virtual-threads: false # JDK 21+ 可设为 true；低版本 JVM 自动回退到守护平台线程
  connections:
    # 1) 本地同步直调 / 单元测试
    sync:
      driver: sync
    # 2) 零依赖内存队列
    memory:
      driver: memory
      default-queue: default
    # 3) 数据库队列（复用 Spring DataSource 或自定义 DatabaseJobStore）
    db:
      driver: database
      default-queue: jobs
      retry-after-seconds: 90
      options:
        table: jqueue_jobs
        failedJobProviderClass: io.github.cevin.jqueue.database.DatabaseFailedJobProvider
        failedTable: jqueue_failed_jobs
    # 4) Redis Lua 驱动（复刻 Laravel List + ZSet + Lua；Spring Boot 中会自动复用 RedisConnectionFactory）
    redis-lua:
      driver: redis-lua
      default-queue: default
      options:
        prefix: "jqueue:"
        migrateIntervalMillis: 1000
        # 未提供 Spring RedisConnectionFactory / JedisPool 时，可回退到直连配置：
        # host: localhost
        # port: 6379
    # 5) Redis Streams 驱动
    redis-stream:
      driver: redis-stream
      default-queue: default
      options:
        prefix: "stream:"
        consumerGroup: my-service
        blockMillis: 100
        migrateIntervalMillis: 1000
        deleteOnAck: true
    # 6) RabbitMQ
    rabbit:
      driver: rabbitmq
      options:
        host: localhost
        port: 5672
        username: guest
        password: guest
    # 7) RocketMQ
    rocket:
      driver: rocketmq
      options:
        namesrvAddr: 127.0.0.1:9876
        producerGroup: my-producer
        consumerGroup: my-consumer
        tag: "*"
    # 8) AWS SQS（内置零 SDK 的 SimpleSqsHttpClient；若传入 SqsClient Bean 则自动复用 AWS SDK）
    sqs:
      driver: sqs
      options:
        accessKey: AKIA...
        secretKey: ...
        region: us-east-1
        prefix: https://sqs.us-east-1.amazonaws.com/123456789012
        waitTimeSeconds: 10
        pullBatchSize: 1 # 可选，1~10，大于 1 时自动批量拉取并缓冲
    # 9) Cloudflare Queues（纯 JDK 17 HttpClient，零额外依赖）
    cf:
      driver: cloudflare
      default-queue: emails
      worker:
        sleep-millis: 5000 # 连接级 Worker 覆盖（可选），未设置时回退到全局 jqueue.worker.*
      queues:
        emails:
          concurrency: 2 # 队列级 Worker 覆盖（可选），优先级高于连接级和全局默认
          sleep-millis: 3000
          virtual-threads: true # 可选，JDK 21+ 启用虚拟线程，低版本自动回退到平台线程
      options:
        accountId: your-account-id
        apiToken: your-api-token
        queueId: your-queue-id
        visibilityTimeout: PT30S
        pullBatchSize: 1 # 可选，1~100，大于 1 时自动批量拉取并缓冲
    # 10) 阿里云 MNS（零额外 SDK 依赖，原生 HMAC-SHA1 签名）
    mns:
      driver: aliyun-mns
      default-queue: emails
      options:
        endpoint: https://123456.mns.cn-hangzhou.aliyuncs.com
        accessKeyId: LTAI...
        accessKeySecret: ...
        waitSeconds: 10
        priority: 8
        pullBatchSize: 1 # 可选，1~16，大于 1 时自动批量拉取并缓冲
    # 11) Apache Kafka（显式配置 DelayedJobStore Bean 或 options.delayedStoreClass 支持延迟任务）
    kafka:
      driver: kafka
      default-queue: orders-topic
      options:
        bootstrapServers: localhost:9092
        groupId: order-workers
        delayPollIntervalMillis: 1000
        delayPollBatchSize: 100
        # requireDelayedStore: true  # 开启后启动期未配置 DelayedJobStore 直接报错阻止启动
```

### 2. Worker 注册与启动

Spring Boot 和 Solon 的 Starter 在同一应用实例内按 **连接名 + 队列名** 去重。默认连接使用异步驱动且自动启动开启时，单独写 `@QueueListener(queue = "orders")` 就会启动一个 Worker。即使 YAML 也声明了这个队列，仍然只有一个 Worker。不同连接上的同名队列各有自己的 Worker。`sync` 驱动由投递线程直接执行任务，跳过后台 Worker 注册。

#### 两个监听器共用一个 Worker

以下是一个独立的内存队列示例。将两个监听方法放在容器管理的 Bean 中。Spring 使用 `io.github.cevin.jqueue.spring.QueueListener`，Solon 使用 `io.github.cevin.jqueue.solon.QueueListener`。

```yaml
jqueue:
  default-connection: work
  auto-start-workers: true
  connections:
    work:
      driver: memory
      queues:
        orders:
          concurrency: 5
```

```java
@QueueListener(queue = "orders", name = "audit", jobs = {"a", "b"}, maxTries = 4)
public void audit(String value) {
    auditService.record(value);
}

@QueueListener(queue = "orders", name = "notify", jobs = {"c", "d"})
public void notifyCustomer(String value) {
    notificationService.send(value);
}
```

`work/orders` 只有 **1 个 Worker，合计 5 个并发消费循环**。它按任务名将 `a`、`b` 交给 `audit`，将 `c`、`d` 交给 `notifyCustomer`。投递到同一队列的 `JQueueJob` 执行自己的 `handle()`。只有 `a`、`b` 继承 `audit` 的 4 次执行上限。

**只使用自包含任务时**，保留上面的 YAML 即可启动 Worker。每个需要轮询的队列都要在 `queues` 下声明，采用默认并发数时可以只写 `orders: { auto-start: true }`。仅设置连接的 `default-queue` 不会创建 Worker。上例可用 `queueDispatcher.dispatchJob(job).onConnection("work").onQueue("orders").sendOrException()` 指定目标。

#### 注册顺序和参数冲突

Starter 按以下顺序处理注册请求。

1. 扫描 `QueueConsumer<T>` Bean，注册处理器并请求创建 Worker。
2. 扫描 `@QueueListener`，注册方法路由。只有 `autoStart = true` 的方法会请求创建 Worker。
3. 遍历 `jqueue.connections.<连接>.queues.<队列>`，为允许自动启动的队列请求创建 Worker。

**首次注册时确定共享 Worker 的参数。** 并发数、空轮询间隔和线程类型优先使用首次注册者的显式设置，缺省字段依次取队列、连接、全局配置。即使队列设了 `auto-start: false`，这些配置仍可被消费者继承。后续注册者复用已有 Worker，保留各自的任务路由和重试策略。

例如队列配置 `concurrency: 5`，同队列的 `QueueConsumer.concurrency()` 返回 `2`，注解又写了 `concurrency = 8`，最终并发数为 **2**。同类 Bean 或方法之间的扫描顺序取决于容器。多个处理器共用队列时，建议将并发数、轮询间隔和线程类型统一写在队列配置上，让各处理器继承。

| 参数 | 内置默认值 | 作用范围 |
| --- | --- | --- |
| `concurrency` | `1` | 共享 Worker 的并发数。`concurrency` 取 `0` 时继承 |
| `sleep-millis` | `200` | 空队列轮询间隔。`sleepMillis = -1` 继承，`0` 表示空轮询后立即继续 |
| `virtual-threads` | `false` | 共享 Worker 的线程类型。`threadType` 取 `DEFAULT` 时继承，取 `PLATFORM` 或 `VIRTUAL` 时显式指定 |
| `shutdown-timeout-seconds` | `10` | Worker 停止时的等待时间 |
| `max-tries` | `1` | 任务和消费者均未指定时的总执行次数 |
| `backoff-seconds` | `0` | 消费者退避策略和任务退避时间均未给出正值时的重试间隔 |
| `exponential-backoff` | `false` | 是否按尝试次数增加退避时间 |

上表列出内置默认值。第 1 节的 YAML 显式设置了 `max-tries: 3` 等示例值。全局参数写在 `jqueue.worker.*`，连接级写在 `jqueue.connections.work.worker.*`，队列级直接写在 `jqueue.connections.work.queues.orders.*` 下。

#### 自动启动开关

`@QueueListener.autoStart` 和队列级 `auto-start` 各自控制一个注册入口，两者默认均为 `true`。全局 `jqueue.auto-start-workers` 默认也是 `true`，控制已注册的 Worker 是否随应用启动。

下表假设使用异步驱动且同一目标没有其他消费者。表中的“未声明”指 YAML 中没有该队列的配置。

| 全局开关 | 注解 `autoStart` | 队列 `auto-start` | 应用启动后的结果 |
| --- | --- | --- | --- |
| 开 | 开 | 未声明或关 | 注解注册，运行 1 个 Worker |
| 开 | 开 | 开 | 两个入口去重，运行 1 个 Worker |
| 开 | 关 | 开 | YAML 注册，运行 1 个 Worker，注解方法仍会处理匹配任务 |
| 任意 | 关 | 未声明或关 | 仅注册方法路由，Worker 数为 0 |
| 开 | 无注解 | 开 | YAML 注册，运行 1 个 Worker，可处理自包含任务 |
| 关 | 开 | 任意 | 注解注册 1 个 Worker，等待手动启动 |
| 关 | 关或无注解 | 开 | YAML 注册 1 个 Worker，等待手动启动 |

即使注解和队列开关都关闭，同一目标上的 `QueueConsumer` Bean 仍会请求注册 Worker。**`autoStart = false` 仍保留方法路由**，只要有 Worker 消费该队列，匹配的任务仍可调用该方法。

#### 手动启动指定队列

将上例的 `jqueue.auto-start-workers` 设为 `false`，保留 `queues.orders` 配置。在 Starter 完成注册后，从注入的 `QueueManager manager` 中取出已有实例。以下代码只启动 `work/orders`。

```java
QueueWorker orders = manager.getManagedWorkers().stream()
        .filter(w -> "work".equals(w.getConnectionName()) && "orders".equals(w.getQueueName()))
        .findFirst()
        .orElseThrow(() -> new IllegalStateException("未注册 work/orders Worker"));

orders.start();
```

可用 `orders.isRunning()` 查看状态，调用 `orders.stop()` 停止。若只想在当前线程尝试处理一条任务，可用 `orders.runNextJob()` 代替 `orders.start()`，返回 `false` 表示本次没有取到任务。

如果所有入口都跳过注册，`getManagedWorkers()` 中就没有该目标。需要自行管理时可调用 `manager.createWorker("work", "orders", WorkerOptions.defaults())` 创建实例，再调用 `start()`。每次调用 `createWorker` 都会创建新实例，参数由传入的 `WorkerOptions` 决定。已有 Worker 时直接复用，避免重复轮询。

### 3. 按任务名路由和重试

Spring 和 Solon 按实际连接、队列、任务名查找监听器。注解省略 `connection` 时使用 `jqueue.default-connection`（默认为 `sync`），省略 `queue` 时使用字面值 `default`。若连接的 `default-queue` 配置为 `orders`，监听方法也要明确指定 `queue = "orders"`。

`jobs` 填写普通任务名。上例的 `audit` 是监听器名称，投递 `a` 或 `b` 便会调用它。若省略 `jobs`，则依次取 `name`、`handler`、`类的全限定名#方法名` 作为唯一匹配名。两个处理器在相同连接和队列上绑定同一任务名会在注册时报告冲突。

```java
queueDispatcher.dispatch("a", "10001").onConnection("work").onQueue("orders").sendOrException();
```

普通任务未匹配处理器时进入失败流程。纯 Java 可用 `manager.getConsumerRegistry().registerForQueue(connection, queue, consumer)` 为指定目标设置兜底消费者。自包含任务按自身类名解析，直接调用 `handle()`。

#### 重试与失败处理

`maxTries` 表示**总执行次数**。发送时的 `.maxTries(n)` 优先于 `JQueueJob.maxTries()`。未指定时，JSON 中 `maxTries` 为 `null`，消费时依次继承消费者、队列、连接和全局 Worker 配置，最终默认执行 1 次。同队列中其他监听器的重试次数独立生效。例如上例投递 `a` 时指定 `.maxTries(1)`，即使 `audit` 配置了 4 次，首次执行失败也会直接进入最终失败流程。

`onFail(JobFailure failure)` 在重试或最终失败时触发，可读取 `lastAttempt()`、`willRetry()`、`exception()`、`event().rawPayload()`。已领取但格式损坏的消息走全局 `QueueInterceptor.onFail`，其中 `preparationFailed()` 为真。拉取阶段的连接异常由 `onWorkerError` 处理。

最终失败时，Worker 先确认任务，再调用 `onFail`，然后写入失败记录。优先使用任务或消费者的 `failedJobProvider()`，其次使用连接选项 `failedJobProvider` 或 `failedJobProviderClass`，最后使用全局 Provider。默认使用 `InMemoryFailedJobProvider`。可选择 `DatabaseFailedJobProvider`、`NoopFailedJobProvider` 或自定义实现。自行在回调里保存时可返回 `NoopFailedJobProvider`。存储异常由 `FAILED_JOB_LOG_ERROR` 记录。

#### 消费者写法

**方式 A：接口风格（`QueueConsumer<T>`）**
```java
@Component
public class SendEmailConsumer implements QueueConsumer<EmailPayload> {
    @Override
    public String queue() {
        return "emails";
    }

    @Override
    public Class<EmailPayload> payloadType() {
        return EmailPayload.class;
    }

    @Override
    public void handle(EmailPayload payload, JobContext context) {
        // 执行任务逻辑；也可调用 context.release(Duration.ofSeconds(30)) 手动延迟重试
    }
}
```

**方式 B：注解风格（`@QueueListener`）**
```java
@Service
public class OrderListeners {
    // 首次注册 Worker 时应用线程和轮询设置。maxTries 只作用于本方法匹配的任务。
    @QueueListener(queue = "orders", connection = "redis-stream", concurrency = 2, sleepMillis = 0,
            maxTries = 3, threadType = WorkerThreadType.VIRTUAL)
    public void onOrderCreated(OrderCreatedEvent event, JobContext context) {
        // 执行任务逻辑
    }
}
```

**方式 C：自包含任务（类 Laravel `dispatch(new Job())`，免注册）**
```java
public record SendWelcomeJob(String email) implements JQueueJob {
    @Override
    public String queue() {
        return "emails";
    }

    @Override
    public void handle(JobContext context) {
        MailService mail = context.getBean(MailService.class); // 自动从 Spring / Solon 容器获取
        mail.sendWelcome(email);
    }
}

// 一行直接投递（或用 dispatchJob(...) 链式覆盖连接/队列/延迟）
queueDispatcher.dispatch(new SendWelcomeJob("a@b.com"));
```

> **载荷设计建议**：默认使用 Jackson 纯 JSON 序列化。派发任务（`JQueueJob` / `dispatch(...)`）时，推荐只传递**业务 ID**（在 `handle` 内再查最新状态）或**扁平、不可变的简单 DTO / `record`**，保持消息轻量、类型清晰且安全。

### 4. 投递任务

```java
queueDispatcher.dispatch(SendEmailConsumer.class, new EmailPayload("a@b.com"))
        .onConnection("redis-lua")
        .onQueue("emails")
        .delay(Duration.ofSeconds(10))
        .send(); // 失败时若需直接抛异常，可改用 sendOrException()
```

### 5. 默认消息结构（JobPayload）

业务对象 `com.example.OrderCreated` 定义为 `record OrderCreated(String orderId) {}`。将以下 `lock` 配置合并到第 2 节示例的 `jqueue` 下。其他锁驱动见[配置唯一任务锁](#配置唯一任务锁)。

```yaml
jqueue:
  lock:
    store: local
    stores:
      local:
        driver: memory
```

将以下方法放在消费者 Bean 中，接收 `order.created` 任务。

```java
@QueueListener(connection = "work", queue = "orders", jobs = {"order.created"})
public void onOrderCreated(OrderCreated event) {
    auditService.record(event.orderId());
}
```

在发送端为订单号设置 5 分钟的唯一锁。

```java
queueDispatcher.dispatch("order.created", new OrderCreated("10001"))
        .onConnection("work").onQueue("orders")
        .traceId("trace-42")
        .unique("10001", Duration.ofMinutes(5))
        .sendOrException();
```

默认 `JacksonJobSerializer` 写出的完整 JSON 如下。每次投递生成新的任务 ID、锁令牌和时间戳。

```json
{
  "id": "a7dff844-0490-4468-b032-9871be53b1d0",
  "handler": "order.created",
  "data": "{\"orderId\":\"10001\"}",
  "dataType": "com.example.OrderCreated",
  "queue": "orders",
  "connection": "work",
  "lock": {
    "store": "local",
    "key": "unique:work.orders:10001",
    "token": "a912df04-3911-4986-9615-f44ba8fe7eb1"
  },
  "maxTries": null,
  "backoffSeconds": 0,
  "timeoutSeconds": 60,
  "pushedAt": "2026-12-30T06:36:26.286524800Z",
  "availableAt": "2026-12-30T06:36:26.286524800Z",
  "metadata": {
    "_jqueue_trace_id": "trace-42"
  },
  "traceId": "trace-42"
}
```

| 字段 | 含义 |
| --- | --- |
| `id` | JQueue 生成的任务标识。驱动还可能分配自己的记录 ID 或消息 ID |
| `connection`、`queue`、`handler` | 投递目标和处理器。自包含任务使用 `jqueue.job:<类的全限定名>` |
| `data`、`dataType` | 对象会先序列化成 JSON 字符串，字符串参数直接保留原文。`dataType` 记录发送对象的运行时类型，普通消费者按声明的参数类型解析 |
| `lock` | 启用唯一任务时保存存储别名、锁键和持有者令牌。未启用时为 `null`。使用未命名的 Provider 时 `store` 可为 `null` |
| `maxTries`、`backoffSeconds`、`timeoutSeconds` | 总执行次数上限、退避秒数、超时提示秒数。`maxTries: null` 表示继承消费端策略。当前尝试次数从 `JobContext.attempts()` 获取 |
| `pushedAt`、`availableAt` | 投递时间和最早可执行时间。默认使用 ISO 8601 时间字符串，延迟投递时后者包含延迟时长 |
| `metadata`、`traceId` | `metadata` 保存字符串键值对。顶层 `traceId` 由 `metadata._jqueue_trace_id` 派生，发送时通过 `.traceId(...)` 或 MDC 设置 |

消费时可以通过 `context.getJob().getPayload()` 获取解析后的消息，通过 `context.getJob().getRawBody()` 查看驱动收到的原文。自定义 `JobSerializer` 可以改变消息格式。

## 纯 Java 使用示例（不依赖 Spring）

```java
try (QueueManager manager = new QueueManager()) {
    manager.registerProvider(new RedisStreamQueueServiceProvider()); // 或 RedisLuaQueueServiceProvider
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("redis-stream", "redis-stream")
            .option("host", "localhost")
            .option("migrateIntervalMillis", 1000)
            .build());
    manager.setDefaultConnection("redis-stream");

    manager.getConsumerRegistry().register("send-email", (payload, ctx) -> {
        System.out.println("Handling: " + payload);
    });

    manager.dispatcher().dispatch("send-email", "hello").sendOrException();

    // 命令行示例只拉取一次。常驻应用可调用 worker.start() 并在应用退出时关闭 Worker。
    try (QueueWorker worker = manager.createWorker("redis-stream", "default", WorkerOptions.defaults())) {
        worker.runNextJob();
    }
}
```

## 连接适配与 Spring 资源复用

连接优先使用显式传入的客户端或连接对象。配置 JDBC `url`、Redis `host`、RabbitMQ `uri`、RocketMQ `namesrvAddr` 或 Kafka `bootstrapServers` 时，驱动按该地址创建客户端。未指定地址时优先复用容器资源，最后使用驱动的默认建连策略。外部客户端由调用方管理生命周期。Spring 项目可以直接提供 Hikari `DataSource`，由驱动按次借还连接。

- **数据库驱动（`DatabaseJobStore` + `JdbcConnectionProvider`）**：
  - 支持 MySQL 5.7/8.x、MariaDB、PostgreSQL、H2 等常见 JDBC 数据库，使用前按下方参考表结构建表即可。
  - **所有时间戳均为秒级 Unix 时间戳**（`available_at`、`reserved_at`、`created_at`、`failed_at`、`expires_at`），与 Laravel `jobs` 表一致。
  - **完全可替换 SQL/ORM**：实现 `DatabaseJobStore` 接口（`insert` / `reserveNext` / `delete` / `release` / `count` 5 个方法）即可对接 MyBatis、JPA、jOOQ 或自定义表结构，通过 `option("jobStore", ...)`、`DatabaseQueueServiceProvider(store)` 或 Spring/Solon `@Bean DatabaseJobStore` 接入。
  - `JdbcConnectionProvider` 统一兼容 `javax.sql.DataSource`、外部管理的 `java.sql.Connection`（不误关）、自定义 `getConnection()/releaseConnection()` 和 JDBC URL；Spring Boot Starter 中自动通过 `DataSourceUtils` 参与 `@Transactional` 事务。

### 参考建表 SQL（全部秒级 Unix 时间戳，供自行建表参考）

**MySQL 5.7 / 8.x / MariaDB**
```sql
CREATE TABLE IF NOT EXISTS jqueue_jobs (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    queue VARCHAR(255) NOT NULL,
    payload LONGTEXT NOT NULL,
    attempts INT UNSIGNED NOT NULL DEFAULT 0,
    reserved_at BIGINT UNSIGNED NULL,
    available_at BIGINT UNSIGNED NOT NULL,
    created_at BIGINT UNSIGNED NOT NULL,
    INDEX idx_jqueue_jobs_queue_state (queue(191), reserved_at, available_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS jqueue_failed_jobs (
    id VARCHAR(64) NOT NULL PRIMARY KEY,
    connection VARCHAR(255) NOT NULL,
    queue VARCHAR(255) NOT NULL,
    payload LONGTEXT NOT NULL,
    exception LONGTEXT NOT NULL,
    failed_at BIGINT UNSIGNED NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS jqueue_locks (
    lock_key VARCHAR(255) NOT NULL PRIMARY KEY,
    owner_token VARCHAR(64) NOT NULL,
    expires_at BIGINT UNSIGNED NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS jqueue_delayed_jobs (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    queue VARCHAR(255) NOT NULL,
    payload LONGTEXT NOT NULL,
    available_at BIGINT UNSIGNED NOT NULL,
    INDEX idx_jqueue_delayed_jobs_due (queue(191), available_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

**PostgreSQL**
```sql
CREATE TABLE IF NOT EXISTS jqueue_jobs (
    id BIGSERIAL PRIMARY KEY,
    queue VARCHAR(255) NOT NULL,
    payload TEXT NOT NULL,
    attempts INT NOT NULL DEFAULT 0,
    reserved_at BIGINT NULL,
    available_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jqueue_jobs_queue_state ON jqueue_jobs (queue, reserved_at, available_at);

CREATE TABLE IF NOT EXISTS jqueue_failed_jobs (
    id VARCHAR(64) PRIMARY KEY,
    connection VARCHAR(255) NOT NULL,
    queue VARCHAR(255) NOT NULL,
    payload TEXT NOT NULL,
    exception TEXT NOT NULL,
    failed_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS jqueue_locks (
    lock_key VARCHAR(255) PRIMARY KEY,
    owner_token VARCHAR(64) NOT NULL,
    expires_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS jqueue_delayed_jobs (
    id BIGSERIAL PRIMARY KEY,
    queue VARCHAR(255) NOT NULL,
    payload TEXT NOT NULL,
    available_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jqueue_delayed_jobs_due ON jqueue_delayed_jobs (queue, available_at);
```

> 内置任务和延迟任务存储按数据库能力选择 `FOR UPDATE SKIP LOCKED` 或条件更新、删除。详见[领取事务与完整 SQL](./jqueue-driver-database/README.md)。

### 分布式 `traceId` 透传（SLF4J MDC）

- 入队时自动捕获当前线程 `MDC.get("traceId")`（也可用 `.traceId("xxx")` 显式指定，或通过 `manager.setTraceIdKey(...)` 修改 key）。
- 消费时自动还原到 Worker 线程的 SLF4J `MDC`（执行完毕在 `finally` 中严格恢复/清理，防止串号），同时可通过 `context.getTraceId()`、`event.traceId()` 获取。
- Worker 的失败/重试日志默认包含 `[traceId=...]`。

### Redis 连接复用

- **Redis 驱动（`RedisClientAdapter`）**：统一兼容 `JedisPool`、单个 `Jedis`、自定义客户端实现，以及 Spring Data Redis 的 `RedisConnectionFactory`（无论底层是 Lettuce 还是 Jedis，在 Spring Boot Starter 中均会自动复用现有连接池，无需重复建池）。

## 全链路回调拦截与优雅停机

通过 `QueueInterceptor` 可以编程式拦截/监控每一步，并在 `QueueEvent` 中拿到连接名、队列名、任务 ID、处理器名、数据类型、payload、重试次数、耗时、元数据与异常（在 Spring Boot / Solon 中直接注册为 Bean 即可自动接入）：

```java
manager.addInterceptor(new QueueInterceptor() {
    @Override
    public boolean onDispatching(QueueEvent event) {
        // 返回 false 可拦截取消本次入队
        return true;
    }

    @Override
    public void onDispatched(QueueEvent event) { }

    @Override
    public void onJobReceived(QueueEvent event) { }

    @Override
    public void onJobStarting(QueueEvent event) { }

    @Override
    public void onJobSucceeded(QueueEvent event) { }

    @Override
    public void onJobException(QueueEvent event) { }

    @Override
    public void onJobRetrying(QueueEvent event) { }

    @Override
    public void onJobFailed(QueueEvent event) { }

    @Override
    public void onWorkerStopping(String conn, String queue) { }

    @Override
    public void onWorkerStopped(String conn, String queue) { }
});

// 纯 Java 项目一键注册优雅停机钩子（排空进行中的任务后再退出）
manager.enableShutdownHook();
```

## 自定义驱动接入（4 种方式）

只要实现 `QueueConnector`、`NamedQueueConnector` 或 `QueueServiceProvider`，即可无缝接入并直接在 YAML 中通过 `driver: xxx` 使用：

1. **Java SPI 自动发现**：在 `META-INF/services/io.github.cevin.jqueue.core.QueueServiceProvider` 中写入实现类全名，`QueueManager.boot()` 自动加载。
2. **配置文件声明类名（`jqueue.drivers.*`）**：
   ```yaml
   jqueue:
     drivers:
       pulsar: com.example.PulsarQueueServiceProvider   # 或实现了 QueueConnector 的类
     connections:
       my-pulsar:
         driver: pulsar
         options:
           serviceUrl: pulsar://localhost:6650
   ```
3. **Spring Bean 自动注册**：实现 `QueueServiceProvider` 或 `NamedQueueConnector`（带 `driverName()`）并注册为 `@Component` / `@Bean`，Starter 自动发现并注册。
4. **编程式注册**：`manager.extend("my-driver", config -> new MyQueue(config))` 或 `manager.registerProvider(new MyProvider())`。

## 日志配置（SLF4J）

JQueue 全部核心与驱动模块统一面向 **SLF4J** 输出日志（Logger 前缀 `io.github.cevin.jqueue`），零日志实现绑定：
- **Spring Boot 3 / 4 项目**：直接在 `application.yml` 中配置即可融入项目原有 Logback / Log4j2：
  ```yaml
  logging:
    level:
      io.github.cevin.jqueue: DEBUG
  ```
- **纯 Java 项目**：引入任意 SLF4J 实现（如 `logback-classic`、`log4j-slf4j2-impl`、`slf4j-simple` 或 `slf4j-jdk14`），按该实现自身配置控制 `io.github.cevin.jqueue` 级别即可。

## 锁、事务、编排与监控接口用法

### 配置唯一任务锁

```yaml
jqueue:
  lock:
    store: local
    ttl-seconds: 300
    stores:
      local:
        driver: memory
      shared:
        driver: redis
        connection: cache
        prefix: "app:lock:"
      sql:
        driver: database
        connection: db
        table: jqueue_locks
  connections:
    cache:
      driver: redis-lua
    db:
      driver: database
    work:
      driver: memory
      lock:
        store: shared
      queues:
        orders:
          lock:
            name: billing
            ttl-seconds: 60
```

各字段依次继承全局、连接、队列、任务的配置。上例的 `shared` 使用 `cache` 已有的 Redis 客户端，`sql` 复用 `db` 的 JDBC 连接提供者。自定义存储可在 `stores.<别名>.class-name` 指定 `JobLockProvider` 实现，或调用 `manager.locks().register("shared", provider)`。

```java
dispatcher.dispatch("charge", order)
        .onConnection("work").onQueue("orders")
        .unique(String.valueOf(order.id()), Duration.ofSeconds(90))
        .send();
```

业务键由发送方提供。使用任务实例可实现 `JQueueJob.uniqueKey()`，传入消费者实例时可实现 `QueueConsumer.uniqueKey(payload)`。两者均支持通过 `lockOptions()` 返回 `LockOptions(store, name, ttlSeconds)`。使用任务名发送时在 `.unique(key, ttl)` 指定，传入 `null` 可继承配置。默认作用域为 `<连接名>.<队列名>`，上述示例的最终 Redis 键为 `app:lock:unique:billing:<订单号>`。

重试沿用同一把锁。完成、最终失败或取消投递时按令牌释放。内存锁的范围是同一个 Provider 实例，跨进程去重可使用共享 Redis 或数据库。租期应覆盖排队、执行和重试时间。数据库锁表的 `owner_token` 保存本次持有者令牌。

### 其他接口

- **事务提交后投递（`afterCommit`）**：`dispatcher.dispatch(...).afterCommit().send()`。Spring Boot Starter 中自动接入 `TransactionSynchronizationManager`；纯 Java 可通过 `manager.setTransactionSupport(...)` 接入自定义事务。
- **唯一任务锁与防并发重叠（`JobLockProvider`）**：统一接口包含 `isConflict(key)` / `acquire(key, token, ttl)` / `release(key, token)`，支持在全局（`jqueue.lock-provider` / Spring & Solon `JobLockProvider` Bean）或单个连接下（`options.lockProvider` / `options.lockProviderClass`）配置，连接级优先于全局；若均未配置且任务使用了 `unique(...)` 排重，则返回 `DispatchResult.failed(...)`（`isSuccess() == false`）。内置三套实现：
  - `InMemoryJobLockProvider`（`jqueue-core`，JVM 进程内）
  - `RedisJobLockProvider`（`jqueue-driver-redis-common`，基于 `SET NX PX`，同时兼容 Jedis 与 Spring Lettuce）
  - `DatabaseJobLockProvider`（`jqueue-driver-database`，基于 `jqueue_locks` 表，兼容 MySQL 5.7/8.x、PG、H2）
- **可插拔延迟任务存储（`DelayedJobStore`）**：统一接口包含 `store(queue, rawPayload, availableAtEpochSeconds)` / `claimDue(queue, nowEpochSeconds, limit)`，内置三套实现供 Kafka 等驱动显式配置：
  - `InMemoryDelayedJobStore`（`jqueue-core`，JVM 进程内）
  - `RedisDelayedJobStore`（`jqueue-driver-redis-common`，基于 Redis ZSet + Lua `CLAIM_DUE_DELAYED` 原子认领）
  - `DatabaseDelayedJobStore`（`jqueue-driver-database`，基于 `jqueue_delayed_jobs` 表，秒级 `available_at`）
- **可插拔 `HttpTransport` 契约**：SQS 轻量 HTTP 客户端与 Cloudflare Queues 默认使用零依赖的 `JdkHttpTransport`（JDK 17 `HttpClient`），可通过以下任意方式替换为 OkHttp / Apache HttpClient 等自定义实现：
  - YAML：`jqueue.http-transport: com.example.OkHttpTransport`（或单连接 `options.httpTransport`）
  - Spring / Solon：声明 `@Bean HttpTransport`
  - 编程式：`manager.setHttpTransport(custom)`
- **驱动专属方法与参数**：YAML 的 `jqueue.connections.<name>.options.*` 会完整透传给各驱动（如 RocketMQ 的 `pullBatchSize`）；如需调用驱动特有方法，可用 `manager.connection("rocket").unwrap(RocketMqQueue.class)` 安全解包。
- **防并发重叠中间件（`WithoutOverlappingMiddleware`）**：在 `consumer.middleware()` 或全局 `consumerRegistry.addMiddleware(...)` 中挂载，支持 `skipOnConflict` 和 `releaseOnConflict`。
- **轻量任务链（`JobChain`）**：`manager.chain().then("step1", d1).then("step2", d2).onCatch("on-error").dispatch()`，前一步成功后自动投递下一步，失败则停止并触发 `onCatch`。
- **轻量批处理（`JobBatch`）**：`manager.batch().name("import").add("work", d1).add("work", d2).then("done").onCatch("err").onFinally("fin").dispatch()`，通过 `JobBatchRepository` 查询进度。
- **监控与运维接口（`QueueAdmin`）**：在 Spring Boot / Solon 中自动注册为 Bean（纯 Java 可调用 `manager.admin()`），提供：
  - 连接/消费者/队列深度查询：`listConnections()`、`listConsumers()`、`getQueueSize(conn, queue)`、`getWorkerQueueSizes()`
  - Worker 运行快照与控制：`getWorkerSnapshots()`、`pauseWorker(...)`、`resumeWorker(...)`、`stopWorker(...)`
  - 失败任务管理：`listFailedJobs()`、`findFailedJob(id)`、`retryFailedJob(id)`、`retryAllFailedJobs()`、`forgetFailedJob(id)`、`flushFailedJobs()`
  - 批处理查询与取消：`listBatches()`、`findBatch(id)`、`cancelBatch(id)`

## 运行示例（`jqueue-example`）

```bash
# 运行全部模块编译与测试（含示例端到端测试）
mvn test

# 运行纯 Java 示例（零 Spring 依赖，H2 内存库）
mvn -pl jqueue-example exec:java -Dexec.mainClass="io.github.cevin.jqueue.example.PureJavaExample"

# 运行 Spring Boot 3 示例（同时演示 memory + H2 database、QueueConsumer 与 @QueueListener）
mvn -pl jqueue-example exec:java -Dexec.mainClass="io.github.cevin.jqueue.example.SpringBootExampleApplication"
```

## 像 Laravel 一样扩展与替换默认过程

1. **任务级自主钩子与策略（`QueueConsumer<T>`）**：
   - `onBefore(payload, ctx)`：执行前检查，可调用 `ctx.delete()` 或 `ctx.release()` 提前跳过。
   - `onSuccess(payload, ctx)`：成功完成回调。
   - `onException(payload, ctx, ex)`：每次异常都会回调，可自主决定 `ctx.delete()`（忽略）、`ctx.fail(ex)`（立即失败）或 `ctx.release(delay)`（自定义延迟重试）。
   - `onFailed(payload, ctx, ex)`：重试耗尽或快速失败时回调。
   - `shouldRetry(ex, attempt)`：指定哪些异常不重试（如参数错误直接进失败表）。
   - `backoffSchedule()` / `retryBackoff(attempt, ex)`：类似 Laravel `$backoff = [1, 5, 10]` 的分级退避。
   - `retryUntil(ctx)`：类似 Laravel `retryUntil()` 的重试截止时间。
   - `middleware()` 与 `ConsumerRegistry.addMiddleware(...)`：任务级与全局中间件管道。
2. **通过 `QueueServiceProvider` 注册或覆盖驱动与核心组件**：
   实现 `QueueServiceProvider` 并重写 `register(QueueManager)`，使用 `manager.extend("my-driver", ...)`、`manager.setSerializer(...)`、`manager.setFailedJobProvider(...)`、`manager.setWorkerFactory(...)`。在 Spring Boot 中直接声明为 `@Bean` 即可自动生效。
3. **通过继承重写单个步骤**：
   - 继承 `AbstractQueue`：重写 `resolveQueue`、`preparePayload`、`beforePush`、`afterPush`、`beforePop`、`afterPop` 等方法。
   - 继承 `QueueWorker`：重写 `popNextJob`、`resolveConsumer`、`calculateRetryDelay`、`handleJobException`、`markJobAsFailed`、`beforeProcess`、`afterProcess` 等方法。
   - 继承 `RedisLuaConnector` 或 `RedisStreamConnector`：重写 `createLuaQueue(...)` 或 `createStreamQueue(...)` 替换对应 Redis 驱动实现。
   - 继承 `ConsumerRegistry`：重写 `resolve(...)` 或 `invoke(...)` 插入全局中间件/上下文透传。
4. **Spring Boot Bean 覆盖**：
   `JQueueAutoConfiguration` 中的核心 Bean 全部使用 `@ConditionalOnMissingBean`，声明自己的 Bean 即可无侵入替换。
5. **语义级日志拦截（`QueueInterceptor#onLog`）**：
   框架内部 Worker 日志统一封装为 `QueueLogEvent`（含 `level`、`category`、`connection`、`queue`、`jobId`、`handler`、`traceId`、`attempt`、`message`、`error`）。重写 `onLog(QueueLogEvent)` 返回 `false` 即可按业务条件静默、采样、限流或改道上报告警，不影响正常重试与失败流转。

## `jqueue-core` 包结构

```text
io.github.cevin.jqueue
├── core                 顶层入口（QueueManager、QueueDispatcher、QueueServiceProvider、QueueException）
├── core.admin           监控与管理接口（QueueAdmin、DefaultQueueAdmin、QueueSizeSnapshot、WorkerSnapshot）
├── core.consumer        消费者、自包含任务与中间件（QueueConsumer、JQueueJob、ConsumerRegistry、JobMiddleware、WithoutOverlappingMiddleware）
├── core.delay           可插拔延迟任务存储（DelayedJobStore、InMemoryDelayedJobStore）
├── core.event           生命周期事件、拦截器与日志拦截（QueueEvent、QueueInterceptor、QueueLogEvent）
├── core.failed          失败任务存储（FailedJobProvider、FailedJobRecord、InMemoryFailedJobProvider、NoopFailedJobProvider）
├── core.flow            任务链与批处理（JobChain、JobBatch、JobBatchDispatcher、JobBatchRepository、InMemoryJobBatchRepository）
├── core.http            可插拔 HTTP 契约（HttpTransport、JdkHttpTransport）
├── core.job             任务契约与载荷（Job、AbstractJob、JobPayload、JobContext）
├── core.lock            唯一任务锁（JobLockProvider、InMemoryJobLockProvider）
├── core.queue           队列契约与连接配置（Queue、AbstractQueue、QueueConnectionConfig）
├── core.serialization   载荷序列化（JobSerializer、JacksonJobSerializer）
├── core.spi             驱动连接器 SPI（QueueConnector、NamedQueueConnector）
├── core.tx              事务提交后投递契约（DispatchTransactionSupport）
├── core.worker          消费引擎（QueueWorker、WorkerFactory、WorkerExecutorFactory、WorkerOptions、WorkerListener）
├── memory               内置内存驱动
└── sync                 内置同步驱动
```

## 从 GitHub Packages 拉取依赖

**1. Maven `~/.m2/settings.xml`**
```xml
<settings xmlns="http://maven.apache.org/SETTINGS/1.0.0"
          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:schemaLocation="http://maven.apache.org/SETTINGS/1.0.0
                              https://maven.apache.org/xsd/settings-1.0.0.xsd">
  <servers>
    <server>
      <id>github</id>
      <username>你的GitHub用户名</username>
      <!-- 需要 Personal Access Token，且具有 read:packages 权限 -->
      <password>你的TOKEN</password>
    </server>
  </servers>
</settings>
```

**2. Maven `pom.xml`**（`repository.id` 需与 `settings.xml` 中的 `server.id` 一致）
```xml
<repositories>
  <repository>
    <id>github</id>
    <url>https://maven.pkg.github.com/cevin/jqueue</url>
  </repository>
</repositories>

<dependencies>
  <dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-spring-boot3-starter</artifactId> <!-- Boot 4 使用 jqueue-spring-boot4-starter -->
    <version>0.1.0</version>
  </dependency>
  <!-- 按需引入驱动 -->
  <dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-redis-lua</artifactId>
    <version>0.1.0</version>
  </dependency>
</dependencies>
```

**3. Gradle `build.gradle.kts`**
```kotlin
repositories {
    maven {
        url = uri("https://maven.pkg.github.com/cevin/jqueue")
        credentials {
            username = providers.gradleProperty("gpr.user").orElse(System.getenv("GITHUB_ACTOR")).orNull
            // 需要 Personal Access Token，且具有 read:packages 权限
            password = providers.gradleProperty("gpr.key").orElse(System.getenv("GITHUB_TOKEN")).orNull
        }
    }
    mavenCentral()
}

dependencies {
    implementation("io.github.cevin:jqueue-spring-boot3-starter:0.1.0") // Boot 4 使用 jqueue-spring-boot4-starter
    // 按需引入驱动
    implementation("io.github.cevin:jqueue-driver-redis-lua:0.1.0")
}
```

## 许可证

本项目采用 [BSD 2-Clause License](https://opensource.org/license/bsd-2-clause)（SPDX: `BSD-2-Clause`）开源。
