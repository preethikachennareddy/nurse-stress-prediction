"""
End-to-end smoke test against a running stack (`docker compose up -d`).

Checks every hop: producer -> Kafka -> Flink (validate, window, score via API)
-> InfluxDB -> API read endpoint, plus the dead-letter topic, the alert path
(Flink alert operator -> stress-alerts -> notifier -> webhook), Prometheus
metrics, the provisioned Grafana dashboards and alert rules, and the site tag
end to end (producer SITES -> Flink -> InfluxDB -> API /sites/... -> Grafana).

CI sets SITES_FILE=sites.ci.json: thresholds of 0 at both sites (so the
placeholder model's scores always open an alert and the path is exercised
deterministically) with K=1 at ward-a and K=2 at ward-b (so each alert must
carry its own site's rule), and WEBHOOK_FAIL_FIRST=2 (the mock webhook rejects
the first two posts, so the notifier's retries are exercised). The real alert
rule comes from training (reports/model_report.md).

Run the stack with a higher malformed rate so the DLQ check is quick:
    MALFORMED_RATE=0.01 docker compose up -d --build
    python scripts/integration_test.py
"""
import json
import math
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import latency  # noqa: E402

from common import (  # noqa: E402
    API,
    API_KEY,
    GRAFANA,
    KAFKA,
    WEBHOOK,
    fail,
    get_json,
    http_status,
    influx,
    log,
    prom,
    prom_vector,
    run_source,
    running_job,
    wait_for,
)
from common import compose_output as compose  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OP = "flink_taskmanager_job_task_operator_"
WARMUP_WINDOWS = 2        # per nurse; they hold events queued while the job was starting
MIN_STEADY_WINDOWS = 10   # per nurse, after warm-up
MAX_P95_MS = float(os.environ.get("E2E_P95_MAX_MS", "30000"))  # sanity bound, not an SLO
P95_QUERY = 'max(flink_taskmanager_job_task_operator_stressE2eLatencyMs{quantile="0.95"})'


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


def _finite(v):
    return v is not None and math.isfinite(v)


def measure_latency(window_s, out=None):
    out = out or os.path.join(ROOT, "reports", "e2e_latency.json")
    """Steady-state end-to-end latency from InfluxDB, cross-checked with the Flink histogram.

    Fails instead of logging NaN: the Prometheus p95 is NaN until the histogram has
    a sample *and* Prometheus has scraped it (every 5 s), so it must be waited for.
    """
    def per_nurse():
        rows = influx('SELECT "e2e_latency_ms" FROM stress_predictions GROUP BY "id"')
        steady = latency.steady_state(rows, WARMUP_WINDOWS)
        return steady if steady and min(len(v) for v in steady.values()) >= MIN_STEADY_WINDOWS else None

    speed = float(os.environ.get("REPLAY_SPEED", "1") or 1)
    timeout = int((WARMUP_WINDOWS + MIN_STEADY_WINDOWS + 2) * window_s / speed) + 120
    steady = wait_for(f">= {MIN_STEADY_WINDOWS} steady-state windows per nurse", per_nurse, timeout, every_s=5)
    summary = latency.summarize(steady)

    def finite_flink_p95():
        v = prom(P95_QUERY)
        return v if _finite(v) else None

    flink_p95 = wait_for("finite Flink p95 in Prometheus", finite_flink_p95, 60)
    result = {
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "measure": "Kafka timestamp of a window's newest event -> prediction at the InfluxDB sink",
        "window_seconds": window_s,
        "replay_speed": speed,
        "warmup_windows_per_nurse": WARMUP_WINDOWS,
        **summary,
        "flink_histogram_p95_ms": flink_p95,
        "flink_histogram_note": "includes warm-up windows and sink batching (<= 1 s)",
        "source": run_source(),
    }
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2)
    log(f"steady-state e2e latency over {summary['windows']} windows: p50 {summary['p50_ms']:.0f} ms, "
        f"p95 {summary['p95_ms']:.0f} ms, max {summary['max_ms']:.0f} ms "
        f"(Flink histogram p95 incl. warm-up: {flink_p95:.0f} ms)")
    if not _finite(summary["p95_ms"]) or summary["p95_ms"] <= 0:
        fail(f"steady-state p95 is not a positive number: {summary['p95_ms']}")
    if summary["p95_ms"] > MAX_P95_MS:
        fail(f"steady-state p95 {summary['p95_ms']:.0f} ms is above the {MAX_P95_MS:.0f} ms sanity bound")
    return result


def sites_config():
    path = os.path.join(ROOT, "config", os.environ.get("SITES_FILE", "sites.json"))
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)["sites"]


def check_sites(expected):
    """The site tag end to end: producer -> Flink -> InfluxDB -> API -> Grafana."""
    sites = {s["site"]: s for s in get_json(f"{API}/sites")}
    for site, nurse in expected.items():
        if sites.get(site, {}).get("nurses", 0) < 1:
            fail(f"site {site} has no nurses in /sites: {sites}")
        got = get_json(f"{API}/sites/{site}/nurses")
        if got != [nurse]:
            fail(f"/sites/{site}/nurses = {got}, expected [{nurse}]")
        s = get_json(f"{API}/sites/{site}/nurses/{nurse}/stress?limit=2")
        if s["site"] != site or s["latest"]["stress_level"] not in (0, 1, 2):
            fail(f"bad site-scoped read for {site}/{nurse}: {s}")
        other = next(n for n in expected.values() if n != nurse)
        if http_status(f"{API}/sites/{site}/nurses/{other}/stress") != 404:
            fail(f"nurse {other} is visible at site {site}")
    tags = {r["value"] for r in influx('SHOW TAG VALUES FROM stress_predictions WITH KEY = "site"')}
    if not set(expected) <= tags:
        fail(f"InfluxDB site tags {tags}, expected {set(expected)}")
    dash = get_json(f"{GRAFANA}/api/dashboards/uid/nurse-stress", auth="admin:admin")["dashboard"]
    variables = [v["name"] for v in dash["templating"]["list"]]
    if variables[:2] != ["site", "nurse"]:
        fail(f"Nurse stress dashboard variables: {variables}")
    log(f"sites OK: {', '.join(f'{s} -> {n}' for s, n in expected.items())}; Grafana has a site variable")


def check_explain(site, nurse):
    """The latest stored window of a nurse can be explained: 3 reasons whose contributions,
    with all the others, add up to the model's raw score."""
    e = get_json(f"{API}/sites/{site}/nurses/{nurse}/explain")
    full = get_json(f"{API}/sites/{site}/nurses/{nurse}/explain?top=16&window_start_ms={e['window_start_ms']}")
    if len(e["reasons"]) != 3 or not all(r["text"] for r in e["reasons"]):
        fail(f"explain returned {e}")
    total = full["base_value"] + sum(r["contribution"] for r in full["reasons"])
    if abs(total - full["raw_score"]) > 1e-2:
        fail(f"SHAP contributions add up to {total}, raw score is {full['raw_score']}")
    if not e["explained_with_the_model_that_scored_it"]:
        fail("stored window was scored by another model than the one serving")
    log(f"explain OK: {site}/{nurse} window {e['window_start_ms']} ({e['stored_prediction']['stress_label']}): "
        f"{e['reasons'][0]['text']}")


def check_api_security(model):
    """Writes need a key, a wrong key is refused, request ids come back, and the API logs are
    JSON lines carrying the request id Flink sends (site/nurse/window_start)."""
    import urllib.request
    body = json.dumps({"nurse_id": "6D", "window_seconds": model["window_seconds"],
                       "features": {f: 1.0 for f in model["feature_names"]}}).encode()

    def post(headers):
        req = urllib.request.Request(f"{API}/v1/predict", data=body, method="POST",
                                     headers={"Content-Type": "application/json", **headers})
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                return r.status, r.headers  # case-insensitive lookups
        except urllib.error.HTTPError as e:
            return e.code, e.headers

    if post({})[0] != 401 or post({"X-API-Key": "not-a-key"})[0] != 401:
        fail("POST /v1/predict without a valid key was not refused")
    status, headers = post({"X-API-Key": API_KEY, "X-Request-ID": "integration-check-1"})
    if status != 200 or headers.get("X-Request-ID") != "integration-check-1":
        fail(f"POST /v1/predict with the ops key: {status}, request id {headers.get('X-Request-ID')}")
    logs = compose("logs", "--no-log-prefix", "--tail", "400", "stress-prediction-service")
    lines = [json.loads(x) for x in logs.splitlines() if x.startswith("{")]
    flink = [x for x in lines if x.get("principal") == "flink" and x.get("path") == "/v1/predict"]
    if not flink or not all(x.get("request_id", "").count("/") == 2 for x in flink):
        fail("no JSON access log line for a Flink call with a site/nurse/window request id")
    if API_KEY in logs or "local-flink-key" in logs:
        fail("an API key appears in the API logs")
    log(f"API security OK: 401 without or with a wrong key, 200 with a key; {len(flink)} Flink calls in "
        f"the JSON access log, e.g. request id {flink[-1]['request_id']}")


def check_alerts():
    """An alert for every site travelled Flink -> stress-alerts -> notifier -> webhook, each with
    its own site's rule from the sites file."""
    configured = sites_config()

    def received():
        got = {b["alert"].get("site"): b for b in get_json(f"{WEBHOOK}/received")
               if b.get("alert", {}).get("status") == "open"}
        return got if set(configured) <= set(got) else None
    by_site = wait_for("an alert from every site at the webhook", received, 240)
    posts = list(by_site.values())
    for site, post in sorted(by_site.items()):
        a = post["alert"]
        log(f"webhook got: {post['text']}")
        for key in ("alert_id", "site", "nurse_id", "status", "reason", "window_start_ms",
                    "opened_window_start_ms", "p_high", "threshold_on", "threshold_off", "k_on", "k_off",
                    "model_version", "emitted_at_ms"):
            if key not in a:
                fail(f"alert payload is missing {key}: {a}")
        if (a["alert_id"] != f"{a['site']}/{a['nurse_id']}:{a['opened_window_start_ms']}"
                or a["reason"] != "sustained_high"):
            fail(f"unexpected alert payload: {a}")
        if a["p_high"] < a["threshold_on"]:
            fail(f"alert opened below its threshold: {a}")
        rule = configured.get(site, {}).get("alerting", {})
        for field, value in rule.items():
            if a[field] != value:
                fail(f"alert at {site} has {field}={a[field]}, the sites file says {value}")
    ids = [(b["alert"]["alert_id"], b["alert"]["status"]) for b in get_json(f"{WEBHOOK}/received")]
    if len(ids) != len(set(ids)):
        fail(f"duplicate alert events reached the webhook: {ids}")
    wait_for("alert metrics in Prometheus",
             lambda: (prom("sum(stress_alert_notifications_total)") or 0) > 0
             and (prom(f"sum({OP}stressAlertsOpened)") or 0) > 0
             and (prom("sum(stress_alerts_active)") or 0) > 0, 90)
    expected_failures = int(os.environ.get("WEBHOOK_FAIL_FIRST", "0") or 0)
    failures = prom("sum(stress_alert_webhook_failures_total)") or 0
    if failures < expected_failures:
        fail(f"webhook rejected {expected_failures} posts but the notifier counted {failures} failures")
    log(f"alerts OK: {len(posts)} opened at the webhook, {failures:.0f} failed posts retried")
    rules = get_json(f"{GRAFANA}/api/v1/provisioning/alert-rules", auth="admin:admin")
    uids = {r["uid"] for r in rules}
    if not {"nurse-stress-alert-open", "nurse-stress-webhook-failing"} <= uids:
        fail(f"Grafana alert rules not provisioned: {uids}")
    log("Grafana alert rules provisioned")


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
    # Every input partition must get data: an idle partition holds the watermark back until
    # the idleness timeout, which shows up as a 20-30 s latency spike, not as an error.
    parts = wait_for("offsets for every stress-topic partition", lambda: prom_vector(
        'kafka_topic_partition_current_offset{topic="stress-topic"}', "partition"), 60)
    if min(parts.values()) <= 0:
        fail(f"a stress-topic partition receives no data (offsets per partition: {parts})")
    log(f"stress-topic offsets per partition: {parts}")
    measure_latency(model["window_seconds"])
    check_sites({"ward-a": "6D", "ward-b": "BG"})
    check_explain("ward-a", "6D")
    check_api_security(model)
    check_alerts()

    dash = get_json(f"{GRAFANA}/api/search?query=", auth="admin:admin")
    titles = {d["title"] for d in dash}
    if not {"Pipeline health", "Nurse stress"} <= titles:
        fail(f"Grafana dashboards not provisioned: {titles}")
    log("Grafana dashboards provisioned")
    log("INTEGRATION TEST PASSED")


if __name__ == "__main__":
    main()
