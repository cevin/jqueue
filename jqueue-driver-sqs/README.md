# jqueue-driver-sqs

AWS SQS 队列驱动（兼容 LocalStack / ElasticMQ）。提供**双实现**：
1. **内置轻量 `SimpleSqsHttpClient`**：基于可插拔 `HttpTransport`（默认 JDK 17 `HttpClient`）+ 原生 `AWS4-HMAC-SHA256` SigV4 签名，**无需引入庞大的 AWS SDK**。
2. **可选 `AwsSdkSqsAdapter`**：`software.amazon.awssdk:sqs` 为 `<optional>true</optional>`，有 AWS SDK 时传入 `SqsClient` 即可直接复用。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-sqs</artifactId>
    <version>0.1.0</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-sqs:0.1.0")
```

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `accessKey` / `secretKey` | - | 提供后自动启用零 SDK 的 `SimpleSqsHttpClient` |
| `sessionToken` | - | 可选临时 STS Token |
| `region` | `us-east-1` | AWS 区域 |
| `endpoint` | AWS 官方地址 | 自定义地址（如 LocalStack `http://localhost:4566/`） |
| `prefix` / `suffix` | `""` | 队列 URL 前缀与队列名后缀 |
| `waitTimeSeconds` | `0` | 长轮询等待秒数（0～20），长轮询请求自动预留至少 `+5s` 的 HTTP 超时缓冲 |
| `pullBatchSize` | `1` | 单次 `ReceiveMessage` 批量条数（1～10），大于 `1` 时驱动内部自动缓冲并按双检锁复用 |
| `timeoutSeconds` / `timeout` | `30` / `PT30S` | HTTP 请求超时时间（两者均支持，默认 30 秒） |
| `httpTransport` | 全局 `manager.getHttpTransport()` | 替换为 OkHttp / Apache HttpClient 等自定义实现 |
| `sqsOperations` / `sqsClient` | - | 直接传入外部客户端对象 |

## 纯 Java / YAML 用法

```yaml
jqueue:
  http-transport: com.example.OkHttpTransport # 可选
  connections:
    sqs:
      driver: sqs
      options:
        accessKey: AKIA...
        secretKey: ...
        region: us-east-1
        prefix: https://sqs.us-east-1.amazonaws.com/123456789012
        waitTimeSeconds: 10
```

> **限制说明**：AWS SQS 原生 `DelaySeconds` 最大为 **900 秒（15 分钟）**，超过会自动截断至 900 秒。
