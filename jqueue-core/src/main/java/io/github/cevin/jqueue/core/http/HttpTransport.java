package io.github.cevin.jqueue.core.http;

import java.time.Duration;
import java.util.Map;

/**
 * Minimal HTTP transport contract so HTTP-based drivers (e.g. SQS simple client, Cloudflare Queues)
 * can use the built-in {@link JdkHttpTransport} by default or be swapped with OkHttp,
 * Apache HttpClient, or any custom high-performance HTTP library via config, provider, or bean.
 */
@FunctionalInterface
public interface HttpTransport {

    record HttpRequestData(
            String method,
            String url,
            Map<String, String> headers,
            String body,
            Duration timeout
    ) {
    }

    record HttpResponseData(int statusCode, String body) {
    }

    HttpResponseData execute(HttpRequestData request) throws Exception;
}
