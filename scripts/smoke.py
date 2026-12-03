#!/usr/bin/env python3
"""Exercise the public API. The optional fault lab stops only this Compose project's workers."""

import argparse
import datetime as dt
import json
import secrets
import subprocess
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
WORKERS = {"worker-a", "worker-b"}


def request(base, path, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    try:
        response = urlopen(Request(base + path, data, {"Content-Type": "application/json"}), timeout=6)
    except HTTPError as failure:
        response = failure
    with response:
        return response.code, json.load(response)


def wait_for(check, label, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            observed = check()
            if observed is not None:
                return observed
        except (URLError, TimeoutError):
            pass
        time.sleep(0.3)
    raise AssertionError(f"Timed out waiting for {label}")


def ready(base, workers):
    def state():
        _, payload = request(base, "/readyz")
        return payload if payload["readyWorkers"] == workers else None

    wait_for(state, f"{workers} ready worker(s)", 45)


def wait_state(base, run_id, expected, timeout=45):
    terminal = {"SUCCEEDED", "FAILED", "REVIEW"}

    def read():
        status, run = request(base, f"/api/runs/{run_id}")
        if status != 200:
            return None
        if run["state"] == expected:
            return run
        if run["state"] in terminal:
            raise AssertionError(f"Expected {expected}, received {run}")
        return None

    return wait_for(read, f"{run_id} → {expected}", timeout)


def payload_factory():
    # Use unrelated UTC slots so a running cron or a previous smoke run cannot reuse ours.
    epoch = dt.datetime(2020, 1, 1, tzinfo=dt.timezone.utc)
    anchor = epoch + dt.timedelta(seconds=32 * secrets.randbelow(3_000_000))

    def payload(offset, job="DAILY_SUMMARY", seconds=0, outcome="SUCCESS"):
        scheduled = anchor + dt.timedelta(seconds=offset)
        return {"job": job, "scheduledAt": scheduled.isoformat().replace("+00:00", "Z"),
                "workSeconds": seconds, "outcome": outcome}

    return payload


def happy_path(base, payload):
    ready(base, 2)
    assert request(base, "/api/runs", {"job": "not-a-job"})[0] == 400
    assert request(base, "/api/runs/unknown")[0] == 404
    requests = [payload(index, seconds=3) for index in range(4)]
    runs = []
    for body in requests:
        code, run = request(base, "/api/runs", body)
        assert code == 202, run
        runs.append(run)
    assert {run["acceptedBy"] for run in runs} == WORKERS, runs
    repeat_code, repeat = request(base, "/api/runs", requests[0])
    assert repeat_code == 200 and repeat["runId"] == runs[0]["runId"], repeat
    conflict_code, conflict = request(base, "/api/runs", {**requests[0], "workSeconds": 4})
    assert conflict_code == 409 and conflict["code"] == "RUN_KEY_CONFLICT", conflict

    completed = [wait_state(base, run["runId"], "SUCCEEDED") for run in runs]
    assert {run["claimedBy"] for run in completed} == WORKERS, completed
    assert {run["result"] for run in completed} == {"Total units: 13"}, completed

    code, broken = request(base, "/api/runs", payload(10, "FEED_IMPORT", outcome="FAILURE"))
    assert code == 202, broken
    failure = wait_state(base, broken["runId"], "FAILED")
    assert failure["errorCode"] == "DEMO_JOB_FAILURE", failure
    code, healthy = request(base, "/api/runs", payload(11, "FEED_IMPORT"))
    assert code == 202, healthy
    assert wait_state(base, healthy["runId"], "SUCCEEDED")["result"] == "Unique items: 2"
    print("PASS: routing, independent claims, duplicate admission, payload conflicts and job failures")


def compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, timeout=45)


def failure_lab(base, payload):
    try:
        pending = payload(12, seconds=45)
        code, run = request(base, "/api/runs", pending)
        assert code == 202, run
        running = wait_state(base, run["runId"], "RUNNING")
        worker = running["claimedBy"]
        assert worker in WORKERS, running
        compose("kill", "-s", "SIGKILL", worker)
        ready(base, 1)
        code, fresh = request(base, "/api/runs", payload(13))
        assert code == 202 and fresh["acceptedBy"] != worker, fresh
        assert wait_state(base, fresh["runId"], "SUCCEEDED")["claimedBy"] != worker
        orphan = wait_state(base, run["runId"], "REVIEW")
        assert orphan["errorCode"] == "LEASE_EXPIRED", orphan
        code, duplicate = request(base, "/api/runs", pending)
        assert code == 200 and duplicate["state"] == "REVIEW" and duplicate["runId"] == run["runId"], duplicate

        compose("start", worker)
        ready(base, 2)
        active = []
        for slot in (15, 16):
            code, job = request(base, "/api/runs", payload(slot, seconds=45))
            assert code == 202, job
            active.append(job["runId"])
        for run_id in active:
            wait_state(base, run_id, "RUNNING")
        code, queued = request(base, "/api/runs", payload(17))
        assert code == 202 and queued["state"] == "QUEUED", queued

        compose("kill", "-s", "SIGKILL", *sorted(WORKERS))
        ready(base, 0)
        code, response = request(base, "/api/runs", payload(14))
        assert code == 503 and response["code"] == "NO_READY_WORKER", response
        compose("start", *sorted(WORKERS))
        ready(base, 2)
        assert wait_state(base, queued["runId"], "SUCCEEDED")["result"] == "Total units: 13"
        for run_id in active:
            assert wait_state(base, run_id, "REVIEW")["errorCode"] == "LEASE_EXPIRED"
        print("PASS: live-worker routing, uncertain executions stay in REVIEW, and the queue survives worker restarts")
    finally:
        compose("start", *sorted(WORKERS))
        ready(base, 2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--failure-lab", action="store_true", help="Stop example workers, verify recovery, and restart them")
    args = parser.parse_args()
    base = args.url.rstrip("/")
    if args.failure_lab and urlsplit(base).hostname not in {"127.0.0.1", "localhost", "::1"}:
        parser.error("The failure lab requires a loopback API address")
    payload = payload_factory()
    happy_path(base, payload)
    if args.failure_lab:
        failure_lab(base, payload)


if __name__ == "__main__":
    main()
