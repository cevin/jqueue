# jqueue-driver-database

基于 JDBC 的数据库队列驱动，支持 MySQL 5.7/8.x、MariaDB、PostgreSQL、H2 等数据库，统一使用**秒级 Unix 时间戳**。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-database</artifactId>
    <version>0.1.0</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-database:0.1.0")
```

> 另需自行引入对应数据库 JDBC 驱动（如 `mysql-connector-j`、`postgresql`、`h2`）。

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `table` | `jqueue_jobs` | 任务表名 |
| `failedTable` | `jqueue_failed_jobs` | 失败任务表名（配合 `DatabaseFailedJobProvider`） |
| `url` / `username` / `password` | - | 无外部连接对象时的 JDBC 直连兜底 |
| `dataSource` | - | 直接传入 `javax.sql.DataSource` |
| `connection` | - | 直接传入外部管理的 `java.sql.Connection`（不会被框架关闭） |
| `connectionProvider` | - | 自定义 `JdbcConnectionProvider` |
| `jobStoreClass` | - | 任务存储实现的全限定类名 |
| `failedJobProvider` / `failedJobProviderClass` | 全局策略 | 失败存储实例或实现类名 |
| `lockProvider` / `lockProviderClass` | 全局策略 | 唯一锁实现实例或类名 |
| `jobStore` | `JdbcDatabaseJobStore` | 自定义 `DatabaseJobStore` 实现（如 MyBatis / JPA / jOOQ） |

## 纯 Java 基本用法

```java
try (QueueManager manager = new QueueManager()) {
    manager.registerProvider(new DatabaseQueueServiceProvider(dataSource, true));
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("db", "database")
            .defaultQueue("emails")
            .retryAfter(Duration.ofSeconds(90))
            .build());

    manager.getConsumerRegistry().register("send-email", (payload, ctx) -> {
        System.out.println("Handling: " + payload + " traceId=" + ctx.getTraceId());
    });

    manager.dispatcher().dispatch("send-email", "hello")
            .onConnection("db")
            .onQueue("emails")
            .delay(Duration.ofSeconds(10))
            .send();
}
```

## Spring Boot 配置与自动复用

```yaml
jqueue:
  default-connection: db
  connections:
    db:
      driver: database
      default-queue: jobs
      retry-after-seconds: 90
      options:
        table: jqueue_jobs
        jobStoreClass: io.github.cevin.jqueue.database.JdbcDatabaseJobStore
        failedJobProviderClass: io.github.cevin.jqueue.database.DatabaseFailedJobProvider
```

- 自动复用 Spring 的 `DataSource` Bean（在存在 `spring-jdbc` 时通过 `DataSourceUtils` 参与 `@Transactional` 事务）。
- 若声明自定义 `@Bean DatabaseJobStore`，会优先替代默认的 `JdbcDatabaseJobStore`。

## 分布式锁与延迟任务存储

- `DatabaseJobLockProvider`（基于 `jqueue_locks` 表，秒级 `expires_at`）：

```java
manager.setJobLockProvider(new DatabaseJobLockProvider(dataSource));
```

- `DatabaseDelayedJobStore`（基于 `jqueue_delayed_jobs` 表，秒级 `available_at`，可搭配 Kafka 等驱动使用）：

```java
manager.setDelayedJobStore(new DatabaseDelayedJobStore(dataSource));
```

## 任务领取与确认

通过 `DatabaseJobStore` 实现入队、领取、确认、释放和计数。锁、失败存储和延迟任务分别由 `JobLockProvider`、`FailedJobProvider` 和 `DelayedJobStore` 负责。显式对象优先，按类名配置时先向容器取 Bean，再尝试带 `JdbcConnectionProvider` 的公开构造器或无参构造器。纯 Java 复用连接池可直接调用 `new JdbcDatabaseJobStore(JdbcConnectionProvider.fromDataSource(dataSource))`。

以下用命名参数展示 MySQL 8 和 PostgreSQL 9.5 及以上版本的内置领取流程。JDBC 实际使用 `?`。应用计算 `now` 和 `expired = now - retryAfter`，时间单位为秒。仅在借到自动提交连接时由驱动开启事务，成功提交，异常回滚，最后恢复自动提交。已有事务由调用方提交或回滚。

```sql
BEGIN;

SELECT id, payload, attempts
FROM jqueue_jobs
WHERE queue = :queue
  AND ((reserved_at IS NULL AND available_at <= :now)
    OR (reserved_at IS NOT NULL AND reserved_at <= :expired))
ORDER BY id ASC
LIMIT 1 FOR UPDATE SKIP LOCKED;

-- 有候选行时，绑定刚读出的 id 和 attempts
UPDATE jqueue_jobs
SET reserved_at = :now, attempts = attempts + 1
WHERE id = :id AND attempts = :attempts
  AND ((reserved_at IS NULL AND available_at <= :now)
    OR (reserved_at IS NOT NULL AND reserved_at <= :expired));

COMMIT;
```

更新 1 行才返回 `StoredJob(id, payload, attempts + 1, now)`。MySQL 5.7 等旧库通过普通查询获取最多 10 个候选行，逐行尝试相同的条件更新。H2 2.2 及以上版本先按序读取候选，再用 `SELECT id FROM jqueue_jobs WHERE id = ? FOR UPDATE SKIP LOCKED` 逐个领取，避免排序时占用其他行。

业务处理完成后，确认和重试分别执行下列语句之一。`claimed_attempts` 和 `reserved_at` 来自本次领取结果，更新 0 行代表本次领取已失效。

```sql
DELETE FROM jqueue_jobs
WHERE id = :id AND attempts = :claimed_attempts AND reserved_at = :reserved_at;

UPDATE jqueue_jobs SET reserved_at = NULL, available_at = :available_at
WHERE id = :id AND attempts = :claimed_attempts AND reserved_at = :reserved_at;
```

延迟任务在同一事务内按 `available_at, id` 领取到期记录、按主键删除，并返回成功删除的消息。该存储支持相同的跳锁策略。

## 参考建表 SQL

MySQL 5.7/8.x 与 PostgreSQL 参考建表 SQL 请见根目录 `README.md`。
