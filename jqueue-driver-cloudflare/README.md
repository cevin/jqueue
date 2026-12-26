# jqueue-driver-cloudflare

Cloudflare Queues 驱动，基于可插拔 `HttpTransport`（默认 JDK 17 `HttpClient`），**零额外 SDK 依赖**，对接 Cloudflare REST API v4（`/messages`、`/messages/batch`、`/messages/pull`、`/messages/ack`）。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-cloudflare</artifactId>
    <version>0.0.1</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-cloudflare:0.0.1")
```

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `accountId` | - | Cloudflare Account ID |
| `apiToken` | - | 拥有 Queues 读写权限的 API Token |
| `queueId` | - | 默认队列对应的 Cloudflare Queue ID |
| `queueIds` | - | 多个逻辑队列名到 Queue ID 的映射（Map） |
| `endpoint` | `https://api.cloudflare.com` | 可自定义代理或测试地址 |
| `visibilityTimeout` | `PT30S` | 拉取消息后的可见性超时 |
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
> - Cloudflare REST API 不提供队列实时积压数查询，`size()` 返回 `-1L`。
