# jqueue-driver-cloudflare

Cloudflare Queues 驱动，基于可插拔 `HttpTransport`（默认 JDK 17 `HttpClient`），**零额外 SDK 依赖**，对接 Cloudflare REST API v4（`/messages`、`/messages/batch`、`/messages/pull`、`/messages/ack`）。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-cloudflare</artifactId>
    <version>0.1.0</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-cloudflare:0.1.0")
```

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `accountId` | 必填 | Cloudflare Account ID |
| `apiToken` | 二选一 | 推荐：拥有 Queues 读写权限的 API Token（`Authorization: Bearer`） |
| `authEmail` / `authKey` | 二选一 | 兼容旧版 Global API Key 鉴权（`X-Auth-Email` + `X-Auth-Key`） |
| `contentType` | `text` | 消息体类型：`text`（字符串）或 `json`（JSON 对象） |
| `queueId` | - | 默认队列对应的 Cloudflare Queue ID |
| `queueIds` | - | 多个逻辑队列名到 Queue ID 的映射（Map） |
| `endpoint` | `https://api.cloudflare.com` | 可自定义代理或测试地址 |
| `visibilityTimeout` | `PT30S` | 拉取消息后的可见性超时 |
| `pullBatchSize` | `1` | 单次 HTTP 拉取批量条数（1～100），大于 `1` 时驱动内部自动缓冲并按双检锁复用 |
| `timeoutSeconds` / `timeout` | `30` / `PT30S` | HTTP 请求超时时间（两者均支持，默认 30 秒） |
| `httpTransport` | 全局 `manager.getHttpTransport()` | 替换为 OkHttp / Apache HttpClient 等自定义实现 |
| `client` | - | 直接传入外部 `CloudflareQueueClient` |

## 纯 Java 基本用法

```java
try (QueueManager manager = new QueueManager()) {
    manager.registerProvider(new CloudflareQueueServiceProvider());
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("cf", "cloudflare")
            .defaultQueue("emails")
            .option("accountId", "your-account-id")
            .option("apiToken", "your-api-token")
            .option("queueId", "your-queue-id")
            .build());

    manager.dispatcher().dispatch("send-email", "hi")
            .onConnection("cf")
            .delay(Duration.ofSeconds(15))
            .send();
}
```

## Spring Boot 配置

```yaml
jqueue:
  connections:
    cf:
      driver: cloudflare
      default-queue: emails
      options:
        accountId: your-account-id
        apiToken: your-api-token
        queueId: your-queue-id
        visibilityTimeout: PT30S
```

> **限制说明**：
> - Cloudflare Queues 最大单条延迟为 **43200 秒（12 小时）**。
> - `size()` 返回最近一次推送/拉取/ACK 响应中 Cloudflare 上报的近似积压数（`metadata.metrics.backlog_count` 或 `message_backlog_count`），尚未收到任何响应前返回 `-1L`。
