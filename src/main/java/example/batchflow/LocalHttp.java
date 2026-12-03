package example.batchflow;

import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;

final class LocalHttp {
    private LocalHttp() {}

    static RestClient client(long timeoutMillis) {
        var transport = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(400))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        var factory = new JdkClientHttpRequestFactory(transport);
        factory.setReadTimeout(Duration.ofMillis(timeoutMillis));
        return RestClient.builder().requestFactory(factory).build();
    }
}
