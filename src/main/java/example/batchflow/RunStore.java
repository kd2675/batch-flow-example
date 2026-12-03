package example.batchflow;

import org.springframework.context.annotation.Profile;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Repository
@Profile("worker")
class RunStore {
    static final int LEASE_SECONDS = 12;
    private final JdbcTemplate jdbc;

    RunStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    Accepted accept(RunRequest request, String workerId) {
        String id = UUID.randomUUID().toString();
        try {
            jdbc.update("""
                    INSERT INTO batch_run (run_id, job, scheduled_at, work_seconds, outcome, state, accepted_by)
                    VALUES (?, ?, ?, ?, ?, 'QUEUED', ?)
                    """, id, request.job().name(), request.scheduledAt().getEpochSecond(), request.workSeconds(),
                    request.outcome().name(), workerId);
        } catch (DuplicateKeyException duplicate) {
            var existing = jdbc.query("SELECT * FROM batch_run WHERE job = ? AND scheduled_at = ?", this::row,
                    request.job().name(), request.scheduledAt().getEpochSecond()).stream().findFirst().orElseThrow(() -> duplicate);
            if (!request.equals(existing.request())) {
                throw new RunConflictException("This job and scheduledAt already belong to a different payload");
            }
            return new Accepted(existing.view(), false);
        }
        return new Accepted(find(id).orElseThrow(), true);
    }

    Optional<RunView> find(String id) {
        return jdbc.query("SELECT * FROM batch_run WHERE run_id = ?", this::row, id).stream().map(SavedRun::view).findFirst();
    }

    // Claim selection and transition share one transaction. The job itself runs after commit.
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Optional<Claim> claimNext(String workerId) {
        var row = jdbc.query("""
                SELECT * FROM batch_run WHERE state = 'QUEUED'
                ORDER BY accepted_at, run_id LIMIT 1 FOR UPDATE SKIP LOCKED
                """, this::row).stream().findFirst();
        if (row.isEmpty()) {
            return Optional.empty();
        }
        SavedRun run = row.get();
        var claim = new Claim(run.view().runId(), UUID.randomUUID().toString(), run.request());
        jdbc.update("""
                UPDATE batch_run SET state = 'RUNNING', claimed_by = ?, claim_token = ?, started_at = CURRENT_TIMESTAMP(3),
                    lease_until = TIMESTAMPADD(SECOND, ?, CURRENT_TIMESTAMP(3))
                WHERE run_id = ?
                """, workerId, claim.token(), LEASE_SECONDS, claim.runId());
        return Optional.of(claim);
    }

    boolean heartbeat(Claim claim) {
        return jdbc.update("""
                UPDATE batch_run SET lease_until = TIMESTAMPADD(SECOND, ?, CURRENT_TIMESTAMP(3))
                WHERE run_id = ? AND claim_token = ? AND state = 'RUNNING' AND lease_until > CURRENT_TIMESTAMP(3)
                """, LEASE_SECONDS, claim.runId(), claim.token()) == 1;
    }

    boolean finish(Claim claim, RunView.State state, String result, String errorCode) {
        if (state != RunView.State.SUCCEEDED && state != RunView.State.FAILED) {
            throw new IllegalArgumentException("finish requires SUCCEEDED or FAILED");
        }
        return jdbc.update("""
                UPDATE batch_run SET state = ?, result = ?, error_code = ?, finished_at = CURRENT_TIMESTAMP(3),
                    lease_until = NULL, claim_token = NULL
                WHERE run_id = ? AND claim_token = ? AND state = 'RUNNING' AND lease_until > CURRENT_TIMESTAMP(3)
                """, state.name(), result, errorCode, claim.runId(), claim.token()) == 1;
    }

    int markExpired() {
        return jdbc.update("""
                UPDATE batch_run SET state = 'REVIEW', error_code = 'LEASE_EXPIRED', finished_at = CURRENT_TIMESTAMP(3),
                    lease_until = NULL, claim_token = NULL
                WHERE state = 'RUNNING' AND lease_until <= CURRENT_TIMESTAMP(3)
                """);
    }

    private SavedRun row(ResultSet row, int index) throws SQLException {
        var request = new RunRequest(RunRequest.Job.valueOf(row.getString("job")),
                Instant.ofEpochSecond(row.getLong("scheduled_at")), row.getInt("work_seconds"),
                RunRequest.Outcome.valueOf(row.getString("outcome")));
        var view = new RunView(row.getString("run_id"), request.job(), request.scheduledAt(),
                RunView.State.valueOf(row.getString("state")), row.getString("accepted_by"), time(row, "accepted_at"),
                row.getString("claimed_by"), time(row, "started_at"), time(row, "lease_until"), time(row, "finished_at"),
                row.getString("result"), row.getString("error_code"));
        return new SavedRun(request, view);
    }

    private static Instant time(ResultSet row, String name) throws SQLException {
        Timestamp timestamp = row.getTimestamp(name);
        return timestamp == null ? null : timestamp.toInstant();
    }

    record Accepted(RunView view, boolean created) {}
    record Claim(String runId, String token, RunRequest request) {}
    private record SavedRun(RunRequest request, RunView view) {}

    static class RunConflictException extends RuntimeException {
        RunConflictException(String message) { super(message); }
    }
}
