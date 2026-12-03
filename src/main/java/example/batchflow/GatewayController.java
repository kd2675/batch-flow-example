package example.batchflow;

import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.Map;

@RestController
@Profile("gateway")
class GatewayController {
    private final WorkerFleet fleet;
    private final RestClient workers = LocalHttp.client(3000);

    GatewayController(WorkerFleet fleet) {
        this.fleet = fleet;
    }

    @GetMapping("/readyz")
    ResponseEntity<Map<String, Object>> ready() {
        var ready = fleet.readyWorkers();
        return ResponseEntity.status(ready.isEmpty() ? HttpStatus.SERVICE_UNAVAILABLE : HttpStatus.OK)
                .body(Map.of("readyWorkers", ready.size()));
    }

    @PostMapping("/api/runs")
    ResponseEntity<?> submit(@RequestBody RunRequest payload) {
        var selected = fleet.next();
        if (selected.isEmpty()) {
            return unavailable();
        }
        try {
            return workers.post().uri(selected.get() + "/internal/runs").body(payload)
                    .exchange((request, response) -> {
                        if (response.getStatusCode().is5xxServerError()) {
                            return error(HttpStatus.BAD_GATEWAY, "ACCEPTANCE_UNKNOWN", "Worker returned a server error after forwarding");
                        }
                        return ResponseEntity.status(response.getStatusCode()).contentType(MediaType.APPLICATION_JSON)
                                .body(response.bodyTo(byte[].class));
                    });
        } catch (RestClientException error) {
            return error(HttpStatus.BAD_GATEWAY, "ACCEPTANCE_UNKNOWN", "Worker response was unavailable after forwarding");
        }
    }

    @GetMapping("/api/runs/{id}")
    ResponseEntity<?> status(@PathVariable String id) {
        var selected = fleet.next();
        if (selected.isEmpty()) {
            return unavailable();
        }
        try {
            return workers.get().uri(selected.get() + "/internal/runs/{id}", id)
                    .exchange((request, response) -> ResponseEntity.status(response.getStatusCode())
                            .contentType(MediaType.APPLICATION_JSON).body(response.bodyTo(byte[].class)));
        } catch (RestClientException error) {
            return error(HttpStatus.BAD_GATEWAY, "STATUS_UNAVAILABLE", "Worker was unavailable during status lookup");
        }
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<ApiError> invalidRequest() {
        return error(HttpStatus.BAD_REQUEST, "INVALID_RUN", "Check job, scheduledAt, workSeconds and outcome");
    }

    private ResponseEntity<ApiError> unavailable() {
        return error(HttpStatus.SERVICE_UNAVAILABLE, "NO_READY_WORKER", "No worker was ready to receive the request");
    }

    private ResponseEntity<ApiError> error(HttpStatus status, String code, String message) {
        return ResponseEntity.status(status).body(new ApiError(code, message));
    }
}
