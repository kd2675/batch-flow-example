package example.batchflow;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ActiveProfiles("worker")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "batch.worker-enabled=false", "batch.worker-id=test", "spring.datasource.username=sa", "spring.datasource.password=",
        "spring.datasource.url=jdbc:h2:mem:batchflowtests;MODE=MySQL;DB_CLOSE_DELAY=-1"
})
class RunStoreTest {
    private static final Instant SLOT = Instant.parse("2026-01-01T00:00:00Z");
    @Autowired RunStore runs;
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void clearTestDatabase() {
        jdbc.update("DELETE FROM batch_run");
    }

    @Test
    void concurrentReceiptsForOneSlotReturnOnePersistentId() throws Exception {
        var request = request(RunRequest.Job.DAILY_SUMMARY, 2);
        var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> { start.await(); return runs.accept(request, "worker-a"); });
            var second = executor.submit(() -> { start.await(); return runs.accept(request, "worker-b"); });
            start.countDown();
            var a = first.get(5, TimeUnit.SECONDS);
            var b = second.get(5, TimeUnit.SECONDS);
            assertThat(a.view().runId()).isEqualTo(b.view().runId());
            assertThat(a.created()).isNotEqualTo(b.created());
        }
        assertThatThrownBy(() -> runs.accept(request(RunRequest.Job.DAILY_SUMMARY, 3), "worker-b"))
                .isInstanceOf(RunStore.RunConflictException.class);
    }

    @Test
    void twoWorkersCanClaimDifferentRunsAndRecordDifferentOutcomes() throws Exception {
        runs.accept(request(RunRequest.Job.DAILY_SUMMARY, 1), "worker-a");
        runs.accept(request(RunRequest.Job.FEED_IMPORT, 1), "worker-a");
        var start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(2)) {
            var a = executor.submit(() -> { start.await(); return runs.claimNext("worker-a"); });
            var b = executor.submit(() -> { start.await(); return runs.claimNext("worker-b"); });
            start.countDown();
            var firstPoll = a.get(5, TimeUnit.SECONDS);
            var secondPoll = b.get(5, TimeUnit.SECONDS);
            assertThat(firstPoll.isPresent() || secondPoll.isPresent()).isTrue();

            // Workers poll again after a locked candidate is skipped.
            var first = firstPoll.orElseGet(() -> runs.claimNext("worker-a").orElseThrow());
            var second = secondPoll.orElseGet(() -> runs.claimNext("worker-b").orElseThrow());
            assertThat(first.runId()).isNotEqualTo(second.runId());
            assertThat(runs.claimNext("worker-c")).isEmpty();
            assertThat(runs.finish(first, RunView.State.SUCCEEDED, "done", null)).isTrue();
            assertThat(runs.finish(second, RunView.State.FAILED, null, "DEMO_JOB_FAILURE")).isTrue();
            assertThat(runs.find(first.runId()).orElseThrow().result()).isEqualTo("done");
            assertThat(runs.find(second.runId()).orElseThrow().errorCode()).isEqualTo("DEMO_JOB_FAILURE");
        }
    }

    @Test
    void expiredClaimIsRecordedWithoutRequeueOrLateCompletion() {
        var request = request(RunRequest.Job.FEED_IMPORT, 1);
        String id = runs.accept(request, "worker-a").view().runId();
        var claim = runs.claimNext("worker-a").orElseThrow();
        assertThat(runs.heartbeat(claim)).isTrue();
        jdbc.update("UPDATE batch_run SET lease_until = TIMESTAMPADD(SECOND, -1, CURRENT_TIMESTAMP(3)) WHERE run_id = ?", id);

        assertThat(runs.heartbeat(claim)).isFalse();
        assertThat(runs.finish(claim, RunView.State.SUCCEEDED, "late", null)).isFalse();
        assertThat(runs.markExpired()).isEqualTo(1);
        assertThat(runs.find(id).orElseThrow().state()).isEqualTo(RunView.State.REVIEW);
        assertThat(runs.claimNext("worker-b")).isEmpty();
        assertThat(runs.accept(request, "worker-b").view().runId()).isEqualTo(id);
    }

    private static RunRequest request(RunRequest.Job job, int workSeconds) {
        return new RunRequest(job, SLOT, workSeconds, RunRequest.Outcome.SUCCESS);
    }
}
