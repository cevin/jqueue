package io.github.cevin.jqueue.core.http;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Default zero-dependency {@link HttpTransport} backed by JDK 17 {@link HttpClient}.
 */
public class JdkHttpTransport implements HttpTransport {

    private final HttpClient client;

    public JdkHttpTransport() {

        this(Duration.ofSeconds(30));
    }

    public JdkHttpTransport(Duration connectTimeout) {

        Duration effective = (connectTimeout == null || connectTimeout.isNegative() || connectTimeout.isZero())
                ? Duration.ofSeconds(30) : connectTimeout;
        this.client = HttpClient.newBuilder()
                .connectTimeout(effective)
                .build();
    }

    public JdkHttpTransport(HttpClient client) {

        this.client = client;
    }

    @Override
    public HttpResponseData execute(HttpRequestData request) throws Exception {

        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(request.url()));

        if (request.timeout() != null && !request.timeout().isNegative() && !request.timeout().isZero()) {
            builder.timeout(request.timeout());
        }

        if (request.headers() != null) {
            request.headers().forEach(builder::header);
        }

        HttpRequest.BodyPublisher publisher = request.body() == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(request.body(), StandardCharsets.UTF_8);
        builder.method(request.method(), publisher);

        HttpResponse<String> response = client.send(builder.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        return new HttpResponseData(response.statusCode(), response.body());
    }
}
