"""
Checkpoint recovery test: kill the Flink TaskManager mid-stream and prove that
no event was lost or double counted.

Procedure
  1. Wait until the job is RUNNING and has completed at least 2 checkpoints.
  2. `docker compose kill taskmanager` (SIGKILL: no graceful shutdown, in-flight
     window state is gone) while the producer keeps writing to Kafka.
  3. Wait KILL_SECONDS, then `docker compose start taskmanager`.
  4. Confirm Flink restored the job from a checkpoint (REST API:
     /jobs/<id>/checkpoints -> latest.restored).
  5. Stop the producer so the input is finite, and let the job drain.
  6. Ground truth: read every message in stress-topic straight from Kafka,
     apply the same validation as the job, and count valid events per
     (nurse, window). Events that went to the late-events topic are excluded.
  7. Compare with n_events of every closed window written to InfluxDB.
     PASS only if every window exists and every count matches exactly.

Why exact counts prove the guarantee: if the job restarted from the right
Kafka offsets but lost window state, counts would be too low; if it re-read
events without restoring state consistently, counts would be too high; if the
sink lost un-flushed writes, windows would be missing.

    LATE_RATE=0 MALFORMED_RATE=0.01 docker compose up -d --build
    python scripts/checkpoint_recovery_test.py
"""
import argparse
import io
import json
import os
import re
import sys
import time
from collections import Counter
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (API, FLINK, KAFKA, compose, fail, get_json, influx, log, running_job,  # noqa: E402
                    wait_for)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NURSE_ID = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
RANGES = {"X": (-128, 128), "Y": (-128, 128), "Z": (-128, 128), "EDA": (0, 100), "HR": (25, 250),
          "TEMP": (15, 45)}
OUT_OF_ORDERNESS_MS = 5000


def checkpoints(job_id):
    return get_json(f"{FLINK}/jobs/{job_id}/checkpoints")


def parse_ts(s):
    base, _, frac = s.partition(".")
    frac = (frac + "000000")[:6]
    dt = datetime.strptime(f"{base}.{frac}", "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def valid_event(rec):
    """Same rules as EventValidator.java. Returns (id, event_time_ms) or None."""
    if not rec.get("id") or not NURSE_ID.match(rec["id"]) or not rec.get("datetime"):
        return None
    try:
        ts = parse_ts(rec["datetime"])
    except ValueError:
        return None
    for k, (lo, hi) in RANGES.items():
        v = rec.get(k)
        if v is None or v != v or not lo <= v <= hi:
            return None
    return rec["id"], ts


def read_topic(topic, decode):
    """Read a topic from the beginning to its current end."""
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False)
    parts = [TopicPartition(topic, p) for p in (c.partitions_for_topic(topic) or [])]
    c.assign(parts)
    c.seek_to_beginning(*parts)
    end = c.end_offsets(parts)
    out = []
    while any(c.position(tp) < end[tp] for tp in parts):
        for records in c.poll(timeout_ms=2000, max_records=5000).values():
            out.extend(decode(r.value) for r in records)
    c.close()
    return out


def ground_truth(window_ms):
    import avro.io
    import avro.schema
    schema = avro.schema.parse(open(os.path.join(ROOT, "schemas", "sensor_event.avsc")).read())
    reader = avro.io.DatumReader(schema)

    def decode(b):
        try:
            return valid_event(reader.read(avro.io.BinaryDecoder(io.BytesIO(b))))
        except Exception:
            return None

    events = [e for e in read_topic("stress-topic", decode) if e]
    late = Counter((d["nurseId"], d["eventTimeMs"]) for d in
                   read_topic("stress-late-events", lambda b: json.loads(b)))
    counts = Counter()
    for nurse, ts in events:
        if late[(nurse, ts)] > 0:
            late[(nurse, ts)] -= 1
            continue
        counts[(nurse, ts // window_ms * window_ms)] += 1
    max_ts = {}
    for nurse, ts in events:
        max_ts[nurse] = max(ts, max_ts.get(nurse, 0))
    return counts, max_ts, len(events)


def run_source():
    """Where this result came from, so the README can cite it (GitHub Actions sets these)."""
    run_id, repo = os.environ.get("GITHUB_RUN_ID"), os.environ.get("GITHUB_REPOSITORY")
    if not run_id or not repo:
        return {"kind": "local"}
    server = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
    return {"kind": "github-actions", "run_id": int(run_id), "commit": os.environ.get("GITHUB_SHA", ""),
            "run_url": f"{server}/{repo}/actions/runs/{run_id}"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kill-seconds", type=int, default=20)
    ap.add_argument("--run-after-restore", type=int, default=30)
    ap.add_argument("--out", default=os.path.join(ROOT, "reports", "checkpoint_recovery.json"))
    args = ap.parse_args()

    window_s = wait_for("API", lambda: get_json(f"{API}/v1/model")["window_seconds"], 180)
    window_ms = window_s * 1000
    job = wait_for("Flink job RUNNING", running_job, 240)
    job_id = job["jid"]
    wait_for(">= 2 completed checkpoints", lambda: checkpoints(job_id)["counts"]["completed"] >= 2, 180)
    before = checkpoints(job_id)
    last_cp = before["latest"]["completed"]
    log(f"last completed checkpoint #{last_cp['id']} ({last_cp['state_size']} bytes state)")

    t_kill = time.time()
    compose("kill", "taskmanager")
    log(f"TaskManager killed; producer keeps writing for {args.kill_seconds}s")
    time.sleep(args.kill_seconds)
    compose("start", "taskmanager")

    def restored():
        cp = checkpoints(job_id)
        r = cp["latest"].get("restored")
        return r if r and running_job() else None

    r = wait_for("job restored from checkpoint", restored, 240)
    recovery_s = round(time.time() - t_kill, 1)
    log(f"restored from checkpoint #{r['id']} ({r.get('external_path')}); {recovery_s}s after kill")

    time.sleep(args.run_after_restore)
    compose("stop", "csv-producer")
    log("producer stopped; waiting for the job to drain")

    def stable():
        a = influx('SELECT count("n_events") FROM stress_predictions')
        time.sleep(15)
        b = influx('SELECT count("n_events") FROM stress_predictions')
        return a == b
    wait_for("output stable", stable, 300, every_s=1)

    expected, max_ts, n_valid = ground_truth(window_ms)
    # Only windows the watermark has certainly passed (it trails the slowest nurse).
    watermark = min(max_ts.values()) - OUT_OF_ORDERNESS_MS - 1000
    closed = {k: v for k, v in expected.items() if k[1] + window_ms <= watermark}
    first = min(k[1] for k in closed)
    last = max(k[1] for k in closed)

    written = {}
    for row in influx(f'SELECT "n_events" FROM stress_predictions WHERE time >= {first}ms '
                      f'AND time <= {last}ms GROUP BY "id"'):
        written[(row["id"], int(row["time"]))] = int(row["n_events"])

    missing = sorted(k for k in closed if k not in written)
    wrong = sorted((k, closed[k], written[k]) for k in closed if k in written and written[k] != closed[k])
    extra = sorted(k for k in written if k not in closed)
    result = {
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "window_seconds": window_s,
        "valid_events_in_topic": n_valid,
        "windows_compared": len(closed),
        "events_in_compared_windows": sum(closed.values()),
        "missing_windows": len(missing),
        "count_mismatches": len(wrong),
        "unexpected_windows": len(extra),
        "restored_checkpoint_id": r["id"],
        "taskmanager_down_seconds": args.kill_seconds,
        "kill_to_restored_seconds": recovery_s,
        "passed": not missing and not wrong and not extra,
        "source": run_source(),
    }
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w") as f:
        json.dump(result, f, indent=2)
    log(json.dumps(result, indent=2))
    if missing:
        log(f"first missing: {missing[:5]}")
    if wrong:
        log(f"first mismatches (window, expected, written): {wrong[:5]}")
    if not result["passed"]:
        fail("events were lost or double counted across the TaskManager failure")
    log(f"PASSED: {result['windows_compared']} windows, {result['events_in_compared_windows']:,} events, "
        "every count exact after a TaskManager kill")


if __name__ == "__main__":
    main()
