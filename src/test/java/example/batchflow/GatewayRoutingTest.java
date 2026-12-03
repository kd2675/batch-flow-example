package example.batchflow;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class GatewayRoutingTest {
    @Test
    void selectsReadyWorkersAndDoesNotForwardAgainWhenAWriteFails() throws IOException {
        var a = new AtomicInteger();
        var b = new AtomicInteger();
        var healthy = new AtomicInteger(200);
        var workerA = worker(a, healthy, 500);
        var workerB = worker(b, new AtomicInteger(200), 202);
        try {
            var fleet = new WorkerFleet(url(workerA) + "," + url(workerB));
            var gateway = new GatewayController(fleet);
            var payload = new RunRequest(RunRequest.Job.DAILY_SUMMARY, Instant.EPOCH, 0, RunRequest.Outcome.SUCCESS);

            fleet.refresh();
            assertThat(gateway.ready().getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(gateway.submit(payload).getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
            assertThat(a.get()).isEqualTo(1);
            assertThat(b.get()).isZero();
            assertThat(gateway.submit(payload).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

            healthy.set(503);
            fleet.refresh();
            assertThat(gateway.submit(payload).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
            assertThat(a.get()).isEqualTo(1);
            assertThat(b.get()).isEqualTo(2);
        } finally {
            workerA.stop(0);
            workerB.stop(0);
        }
    }

    @Test
    void reportsNoReadyWorkerBeforeForwarding() {
        var gateway = new GatewayController(new WorkerFleet(""));
        var payload = new RunRequest(RunRequest.Job.DAILY_SUMMARY, Instant.EPOCH, 0, RunRequest.Outcome.SUCCESS);
        var response = gateway.submit(payload);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(response.getBody()).isEqualTo(new ApiError("NO_READY_WORKER", "No worker was ready to receive the request"));
    }

    private static HttpServer worker(AtomicInteger posts, AtomicInteger health, int postStatus) throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/actuator/health/readiness", exchange -> {
            exchange.sendResponseHeaders(health.get(), -1);
            exchange.close();
        });
        server.createContext("/internal/runs", exchange -> {
            posts.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(postStatus, -1);
            exchange.close();
        });
        server.start();
        return server;
    }

    private static String url(HttpServer server) {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }
}
