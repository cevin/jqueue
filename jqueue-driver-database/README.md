# jqueue-driver-database

基于 JDBC 的数据库队列驱动，支持 MySQL 5.7/8.x、MariaDB、PostgreSQL、H2 等数据库，统一使用**秒级 Unix 时间戳**。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-database</artifactId>
    <version>0.0.1</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-database:0.0.1")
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

## 高并发认领优化建议（`SKIP LOCKED`）

默认的 `JdbcDatabaseJobStore` 与 `DatabaseDelayedJobStore` 为兼顾 MySQL 5.7、PostgreSQL、H2 等多种数据库的通用兼容性，使用事务与受影响行数判定来保证并发安全。在 **MySQL 8.x** 或 **PostgreSQL 9.5+** 的高并发多实例场景下，建议自行实现 `DatabaseJobStore` / `DelayedJobStore` 并使用 `SELECT ... FOR UPDATE SKIP LOCKED` 减少行锁竞争：

- **MySQL 8.x / PostgreSQL 示例**：
  ```sql
  SELECT id, payload FROM jqueue_delayed_jobs
  WHERE queue = ? AND available_at <= ?
  ORDER BY available_at ASC, id ASC
  LIMIT ?
  FOR UPDATE SKIP LOCKED;
  ```
- 搭配 `DELETE FROM jqueue_delayed_jobs WHERE id = ?`（同一事务内执行）即可在避免重复认领的同时跳过其他实例正在锁定的行。

## 参考建表 SQL

MySQL 5.7/8.x 与 PostgreSQL 参考建表 SQL 请见根目录 `README.md`。
