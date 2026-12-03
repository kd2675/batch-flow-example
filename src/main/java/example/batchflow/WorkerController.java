package example.batchflow;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/runs")
@Profile("worker")
class WorkerController {
    private final RunStore store;
    private final String workerId;

    WorkerController(RunStore store, @Value("${batch.worker-id}") String workerId) {
        this.store = store;
        this.workerId = workerId;
    }

    @PostMapping
    ResponseEntity<RunView> accept(@RequestBody RunRequest request) {
        RunStore.Accepted accepted = store.accept(request, workerId);
        return ResponseEntity.status(accepted.created() ? HttpStatus.ACCEPTED : HttpStatus.OK).body(accepted.view());
    }

    @GetMapping("/{id}")
    ResponseEntity<?> status(@PathVariable String id) {
        var run = store.find(id);
        if (run.isPresent()) {
            return ResponseEntity.ok(run.get());
        }
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(new ApiError("RUN_NOT_FOUND", "Run does not exist"));
    }

    @ExceptionHandler(RunStore.RunConflictException.class)
    ResponseEntity<ApiError> conflict(RunStore.RunConflictException error) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(new ApiError("RUN_KEY_CONFLICT", error.getMessage()));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<ApiError> invalidRequest() {
        return ResponseEntity.badRequest().body(new ApiError("INVALID_RUN", "Check job, scheduledAt, workSeconds and outcome"));
    }
}
