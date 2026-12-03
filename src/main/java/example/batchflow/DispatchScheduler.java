package example.batchflow;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

@Component
@Profile("scheduler")
@ConditionalOnProperty(name = "batch.scheduler-enabled", havingValue = "true")
class DispatchScheduler {
    private static final Logger LOG = LoggerFactory.getLogger(DispatchScheduler.class);
    private final String gatewayUrl;
    private final RestClient gateway = LocalHttp.client(4000);

    DispatchScheduler(@Value("${batch.gateway-url}") String gatewayUrl) {
        this.gatewayUrl = gatewayUrl;
    }

    @Scheduled(cron = "5 * * * * *", zone = "UTC")
    void summary() {
        dispatch(RunRequest.Job.DAILY_SUMMARY, 2);
    }

    @Scheduled(cron = "35 */3 * * * *", zone = "UTC")
    void feedImport() {
        dispatch(RunRequest.Job.FEED_IMPORT, 3);
    }

    private void dispatch(RunRequest.Job job, int seconds) {
        Instant slot = Instant.now().truncatedTo(ChronoUnit.MINUTES);
        var payload = new RunRequest(job, slot, seconds, RunRequest.Outcome.SUCCESS);
        try {
            gateway.post().uri(gatewayUrl + "/api/runs").body(payload).exchange((request, response) -> {
                var status = response.getStatusCode();
                if (status.is2xxSuccessful()) {
                    var accepted = response.bodyTo(RunView.class);
                    if (accepted != null && accepted.runId() != null) {
                        LOG.info("event=ACCEPTED job={} scheduledAt={} runId={}", job, slot, accepted.runId());
                    } else {
                        LOG.warn("event=ACCEPTANCE_UNKNOWN job={} scheduledAt={} reason=MISSING_RUN_ID", job, slot);
                    }
                } else {
                    var error = response.bodyTo(ApiError.class);
                    String code = error == null ? "HTTP_" + status.value() : error.code();
                    boolean rejected = status.is4xxClientError() || "NO_READY_WORKER".equals(code);
                    LOG.warn("event={} job={} scheduledAt={} reason={}",
                            rejected ? "REJECTED" : "ACCEPTANCE_UNKNOWN", job, slot, code);
                }
                return null;
            });
        } catch (RestClientException error) {
            LOG.warn("event=ACCEPTANCE_UNKNOWN job={} scheduledAt={} reason={}", job, slot, error.getClass().getSimpleName());
        }
    }
}
