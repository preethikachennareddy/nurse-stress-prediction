"""
Runbook drills: break the running stack the way production breaks, and check
that the runbook (docs/runbook.md) describes what actually happens.

    docker compose up -d --build
    python scripts/runbook_drills.py            # both drills, ~4 minutes
    python scripts/runbook_drills.py api-down   # one drill

Drill "api-down" (runbook scenario 2): the prediction service is stopped for
DOWN_S seconds. Expected: the Flink job stays RUNNING (no restart), windows
that close meanwhile go to stress-dlq as prediction_failed after the retries,
and predictions resume on their own once the service is back.

Drill "kafka-restart" (runbook scenario 3): the broker is restarted. Expected:
the job recovers on its own (it may restart from a checkpoint), the producer
reconnects, and predictions resume, without anyone touching Flink.

Writes reports/runbook_drills.json (with the CI run that produced it).
CI runs it after the recovery test (job End-to-end).
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (API, FLINK, KAFKA, compose, fail, get_json, influx, log, run_source,  # noqa: E402
                    running_job, wait_for)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOWN_S = int(os.environ.get("DRILL_DOWN_S", "30"))


def newest_window_ms():
    rows = influx('SELECT last("stress_level") FROM stress_predictions')
    return int(rows[0]["time"]) if rows else 0


def written_since(t_ms):
    """Predictions written to InfluxDB for windows that started after t_ms (event time)."""
    rows = influx(f'SELECT count("stress_level") FROM stress_predictions WHERE time > {int(t_ms)}ms')
    return int(rows[0]["count"]) if rows else 0


def dlq_since(wall_ms, reason):
    from kafka import KafkaConsumer
    c = KafkaConsumer("stress-dlq", bootstrap_servers=KAFKA, auto_offset_reset="earliest",
                      enable_auto_commit=False, consumer_timeout_ms=5000)
    found = []
    for msg in c:
        if msg.timestamp >= wall_ms:
            d = json.loads(msg.value)
            if d.get("reason") == reason:
                found.append(d)
    c.close()
    return found


def restarts(jid):
    return get_json(f"{FLINK}/jobs/{jid}").get("status-counts", {}), \
        get_json(f"{FLINK}/jobs/{jid}/exceptions?maxExceptions=20").get("exceptionHistory", {}).get("entries", [])


def drill_api_down():
    job = wait_for("Flink job RUNNING", running_job, 120)
    _, before_exc = restarts(job["jid"])
    t0 = int(time.time() * 1000)
    compose("stop", "stress-prediction-service")
    time.sleep(DOWN_S)
    still = running_job()
    if not still or still["jid"] != job["jid"]:
        fail(f"job not RUNNING while the API was down: {still}")
    compose("start", "stress-prediction-service")
    back = time.time()
    wait_for("API healthy again", lambda: get_json(f"{API}/health")["status"] == "ok", 120)
    resumed_from = newest_window_ms()
    wait_for("new predictions after the API came back", lambda: written_since(resumed_from) > 0, 180)
    resumed_s = round(time.time() - back, 1)
    failed = wait_for("prediction_failed dead letters for the outage",
                      lambda: dlq_since(t0, "prediction_failed") or None, 60)
    _, after_exc = restarts(job["jid"])
    still = running_job()
    if not still or still["jid"] != job["jid"]:
        fail("job changed or stopped during the API outage drill")
    result = {
        "drill": "api-down", "down_seconds": DOWN_S, "job_stayed_running": True,
        "job_exceptions_during_drill": len(after_exc) - len(before_exc),
        "windows_to_dlq_as_prediction_failed": len(failed),
        "example_dlq_detail": failed[0].get("detail", "")[:200],
        "seconds_from_api_start_to_new_prediction": resumed_s,
        "passed": True,
    }
    log(f"api-down OK: {len(failed)} windows to the DLQ, job kept running, predictions resumed "
        f"{resumed_s} s after the API was started")
    return result


def drill_kafka_restart():
    job = wait_for("Flink job RUNNING", running_job, 120)
    before = newest_window_ms()
    compose("restart", "kafka")
    t_restart = time.time()
    job2 = wait_for("Flink job RUNNING after the broker restart", running_job, 240)
    wait_for("new predictions after the broker restart", lambda: written_since(before) > 0, 300)
    resumed_s = round(time.time() - t_restart, 1)
    _, exc = restarts(job2["jid"])
    result = {
        "drill": "kafka-restart", "same_job": job2["jid"] == job["jid"],
        "job_exceptions_total": len(exc),
        "example_exception": (exc[0].get("exceptionName") if exc else None),
        "seconds_from_restart_to_new_prediction": resumed_s,
        "passed": True,
    }
    log(f"kafka-restart OK: predictions resumed {resumed_s} s after the restart "
        f"({len(exc)} job exceptions recorded, no manual action)")
    return result


DRILLS = {"api-down": drill_api_down, "kafka-restart": drill_kafka_restart}


def main(argv):
    names = argv or list(DRILLS)
    results = [DRILLS[n]() for n in names]
    out = os.path.join(ROOT, "reports", "runbook_drills.json")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as fh:
        json.dump({"checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                   "source": run_source(), "drills": results}, fh, indent=2)
    log(f"wrote {out}")
    log("RUNBOOK DRILLS PASSED")


if __name__ == "__main__":
    main(sys.argv[1:])
