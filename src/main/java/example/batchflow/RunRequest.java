package example.batchflow;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

record RunRequest(Job job, Instant scheduledAt, int workSeconds, Outcome outcome) {
    RunRequest {
        if (job == null || scheduledAt == null) {
            throw new IllegalArgumentException("job and scheduledAt are required");
        }
        if (workSeconds < 0 || workSeconds > 60) {
            throw new IllegalArgumentException("workSeconds must be between 0 and 60");
        }
        scheduledAt = scheduledAt.truncatedTo(ChronoUnit.SECONDS);
        outcome = outcome == null ? Outcome.SUCCESS : outcome;
    }

    enum Job { DAILY_SUMMARY, FEED_IMPORT }
    enum Outcome { SUCCESS, FAILURE }
}
