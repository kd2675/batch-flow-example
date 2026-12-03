package example.batchflow;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

@Component
@Profile("gateway")
class WorkerFleet {
    private final RestClient probes;
    private final List<String> configured;
    private final AtomicLong position = new AtomicLong();
    private volatile List<String> ready = List.of();

    WorkerFleet(@Value("${batch.worker-urls}") String urls) {
        configured = Arrays.stream(urls.split(",")).map(String::strip).filter(url -> !url.isEmpty()).distinct().toList();
        probes = LocalHttp.client(600);
    }

    @Scheduled(fixedDelay = 1000)
    void refresh() {
        ready = configured.stream().filter(this::isReady).toList();
    }

    List<String> readyWorkers() {
        return ready;
    }

    Optional<String> next() {
        var candidates = ready;
        if (candidates.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(candidates.get(Math.floorMod(position.getAndIncrement(), candidates.size())));
    }

    private boolean isReady(String url) {
        try {
            return probes.get().uri(url + "/actuator/health/readiness")
                    .exchange((request, response) -> response.getStatusCode().is2xxSuccessful());
        } catch (RestClientException error) {
            return false;
        }
    }
}
