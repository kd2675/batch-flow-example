package example.batchflow;

import java.time.Instant;

record RunView(String runId, RunRequest.Job job, Instant scheduledAt, State state, String acceptedBy,
               Instant acceptedAt, String claimedBy, Instant startedAt, Instant leaseUntil, Instant finishedAt,
               String result, String errorCode) {
    enum State { QUEUED, RUNNING, SUCCEEDED, FAILED, REVIEW }
}
