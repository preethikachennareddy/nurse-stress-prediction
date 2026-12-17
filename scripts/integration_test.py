"""
End-to-end smoke test against a running stack (`docker compose up -d`).

Checks every hop: producer -> Kafka -> Flink (validate, window, score via API)
-> InfluxDB -> API read endpoint, plus the dead-letter topic, Prometheus
metrics and the provisioned Grafana dashboards.

Run the stack with a higher malformed rate so the DLQ check is quick:
    MALFORMED_RATE=0.01 docker compose up -d --build
    python scripts/integration_test.py
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (API, GRAFANA, KAFKA, fail, get_json, influx, log, prom, running_job,  # noqa: E402
                    wait_for)


def dead_letters(min_count, timeout_s):
    from kafka import KafkaConsumer
    c = KafkaConsumer("stress-dlq", bootstrap_servers=KAFKA, auto_offset_reset="earliest",
                      enable_auto_commit=False, consumer_timeout_ms=timeout_s * 1000)
    seen = []
    for msg in c:
        seen.append(json.loads(msg.value))
        if len(seen) >= min_count:
            break
    c.close()
    return seen


def main():
    wait_for("API healthy", lambda: get_json(f"{API}/health")["status"] == "ok", 180)
    model = get_json(f"{API}/v1/model")
    log(f"model {model['model_version']}, window {model['window_seconds']}s")
    wait_for("Flink job RUNNING", running_job, 240)

    timeout = model["window_seconds"] * 3 + 120
    wait_for("predictions in InfluxDB", lambda: influx('SELECT count("stress_level") FROM stress_predictions'),
             timeout)
    nurses = wait_for("API lists nurses", lambda: get_json(f"{API}/nurses"), 60)
    log(f"nurses: {nurses}")
    for n in ("6D", "BG"):
        if n not in nurses:
            fail(f"nurse {n} missing from /nurses")
        s = get_json(f"{API}/nurses/{n}/stress?limit=3")
        latest = s["latest"]
        if latest["stress_level"] not in (0, 1, 2) or not latest["probabilities"]:
            fail(f"bad latest score for {n}: {latest}")
        log(f"{n}: {latest['stress_label']} (window {latest['window_start_ms']}, "
            f"{latest['n_events']} events, e2e {latest['end_to_end_latency_ms']} ms)")

    dl = dead_letters(3, 120)
    if len(dl) < 3:
        fail(f"expected malformed events in stress-dlq, found {len(dl)}")
    log(f"dead letters: {sorted({d['reason'] for d in dl})}")
    for d in dl:
        if not d.get("reason") or "payload" not in d:
            fail(f"dead letter without reason/payload: {d}")

    wait_for("Flink metrics in Prometheus",
             lambda: (prom("sum(flink_taskmanager_job_task_operator_stressEventsValid)") or 0) > 0, 90)
    wait_for("API metrics in Prometheus",
             lambda: (prom("sum(stress_predictions_total)") or 0) > 0, 90)
    p95 = prom('max(flink_taskmanager_job_task_operator_stressE2eLatencyMs{quantile="0.95"})')
    log(f"p95 end-to-end latency: {p95} ms")

    dash = get_json(f"{GRAFANA}/api/search?query=", auth="admin:admin")
    titles = {d["title"] for d in dash}
    if not {"Pipeline health", "Nurse stress"} <= titles:
        fail(f"Grafana dashboards not provisioned: {titles}")
    log("Grafana dashboards provisioned")
    log("INTEGRATION TEST PASSED")


if __name__ == "__main__":
    main()
