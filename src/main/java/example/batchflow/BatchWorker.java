package example.batchflow;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@Profile("worker")
@ConditionalOnProperty(name = "batch.worker-enabled", havingValue = "true", matchIfMissing = true)
class BatchWorker {
    private static final Logger LOG = LoggerFactory.getLogger(BatchWorker.class);
    private final RunStore store;
    private final String workerId;
    private volatile RunStore.Claim active;

    BatchWorker(RunStore store, @Value("${batch.worker-id}") String workerId) {
        this.store = store;
        this.workerId = workerId;
    }

    @Scheduled(fixedDelay = 500)
    void poll() {
        store.claimNext(workerId).ifPresent(this::run);
    }

    @Scheduled(fixedDelay = 3000)
    void maintainLeases() {
        RunStore.Claim claim = active;
        if (claim != null) {
            store.heartbeat(claim);
        }
        int expired = store.markExpired();
        if (expired > 0) {
            LOG.warn("event=LEASE_EXPIRED worker={} runs={}", workerId, expired);
        }
    }

    private void run(RunStore.Claim claim) {
        active = claim;
        LOG.info("event=RUN_STARTED worker={} runId={} job={}", workerId, claim.runId(), claim.request().job());
        try {
            Thread.sleep(claim.request().workSeconds() * 1000L);
            if (claim.request().outcome() == RunRequest.Outcome.FAILURE) {
                finish(claim, RunView.State.FAILED, null, "DEMO_JOB_FAILURE");
            } else {
                finish(claim, RunView.State.SUCCEEDED, result(claim.request().job()), null);
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            LOG.warn("event=RUN_INTERRUPTED worker={} runId={}", workerId, claim.runId());
        } catch (DataAccessException error) {
            LOG.error("event=FINISH_UNCONFIRMED worker={} runId={}", workerId, claim.runId(), error);
        } finally {
            active = null;
        }
    }

    private void finish(RunStore.Claim claim, RunView.State state, String result, String errorCode) {
        if (store.finish(claim, state, result, errorCode)) {
            LOG.info("event=RUN_FINISHED worker={} runId={} status={}", workerId, claim.runId(), state);
        } else {
            LOG.warn("event=LEASE_LOST worker={} runId={}", workerId, claim.runId());
        }
    }

    private String result(RunRequest.Job job) {
        return switch (job) {
            case DAILY_SUMMARY -> "Total units: " + List.of(4, 7, 2).stream().mapToInt(Integer::intValue).sum();
            case FEED_IMPORT -> "Unique items: " + List.of("article-a", "article-a", "article-b").stream().distinct().count();
        };
    }
}
