# jqueue-driver-aliyun-mns

零额外 SDK 依赖的阿里云消息服务 MNS（Message Service）队列驱动，基于可插拔 `HttpTransport`（默认 JDK 17 `JdkHttpTransport`）与原生 `HMAC-SHA1` 签名（`Authorization: MNS <AccessKeyId>:<Signature>`）。

## 引入依赖（Maven / Gradle）

```xml
<dependency>
    <groupId>io.github.cevin</groupId>
    <artifactId>jqueue-driver-aliyun-mns</artifactId>
    <version>0.1.0</version>
</dependency>
```

```kotlin
implementation("io.github.cevin:jqueue-driver-aliyun-mns:0.1.0")
```

## 配置项（`jqueue.connections.<name>.options`）

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `endpoint` | 必填 | MNS 队列接入点（如 `https://<accountId>.mns.cn-hangzhou.aliyuncs.com`） |
| `accessKeyId` | 必填 | 阿里云 AccessKey ID |
| `accessKeySecret` | 必填 | 阿里云 AccessKey Secret |
| `securityToken` | - | 可选 STS 临时令牌（`x-mns-security-token`） |
| `base64Encode` | `true` | 是否对消息体做 Base64 编解码 |
| `waitSeconds` | `0` | 长轮询等待秒数（`0`–`30`），长轮询请求自动预留至少 `+5s` 的 HTTP 超时缓冲 |
| `pullBatchSize` | `1` | 单次 `BatchReceiveMessage` 批量条数（`1`–`16`），大于 `1` 时驱动内部自动缓冲并按双检锁复用 |
| `priority` | `8` | 消息优先级（`1`–`16`，值越小优先级越高） |
| `timeoutSeconds` / `timeout` | `30` / `PT30S` | HTTP 请求超时时间（两者均支持，未配置默认 30 秒） |
| `httpTransport` | 全局 `HttpTransport` | 单独覆盖 HTTP 传输实现 |
| `client` | - | 直接传入外部 `AliyunMnsClient` 实例 |

## 纯 Java 基本用法

```java
try (QueueManager manager = new QueueManager()) {
    manager.registerProvider(new AliyunMnsQueueServiceProvider());
    manager.boot();

    manager.addConnectionConfig(QueueConnectionConfig.builder("mns", "aliyun-mns")
            .defaultQueue("emails")
            .option("endpoint", "https://123456.mns.cn-hangzhou.aliyuncs.com")
            .option("accessKeyId", "LTAI...")
            .option("accessKeySecret", "...")
            .option("waitSeconds", 10)
            .build());

    manager.dispatcher().dispatch("send-email", "hello")
            .onConnection("mns")
            .delay(Duration.ofSeconds(15))
            .sendOrException();
}
```

## Spring Boot 配置示例

```yaml
jqueue:
  connections:
    mns:
      driver: aliyun-mns
      default-queue: emails
      options:
        endpoint: https://123456.mns.cn-hangzhou.aliyuncs.com
        accessKeyId: LTAI...
        accessKeySecret: ...
        waitSeconds: 10
        priority: 8
```

## 延迟与重试范围

- `later(...)` 延迟秒数自动截断至 MNS `SendMessage` 上限 **604800 秒（7 天）**。
- `release(...)` 通过 MNS `ChangeMessageVisibility` API 更新可见性超时时间，范围自动规范到 **1–43200 秒（12 小时）**。
- `size(...)` 调用 `GetQueueAttributes` 返回 `ActiveMessages + InactiveMessages + DelayMessages`。
