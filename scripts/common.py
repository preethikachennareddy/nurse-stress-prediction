"""Small helpers shared by the end-to-end scripts (stdlib + kafka-python + avro only)."""
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

API = "http://localhost:8000"
FLINK = "http://localhost:8081"
INFLUX = "http://localhost:8086"
PROMETHEUS = "http://localhost:9090"
GRAFANA = "http://localhost:3000"
KAFKA = "localhost:29092"
WEBHOOK = "http://localhost:8099"
SCHEMA_REGISTRY = "http://localhost:8085"
# Operator key for the prediction API (docker-compose.yml default; set API_KEY for another stack).
API_KEY = os.environ.get("API_KEY", "local-ops-key")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "data"))


def SensorDecoder(registry_url=SCHEMA_REGISTRY):  # noqa: N802 - kept as the name callers use
    from schema_registry import SensorDecoder as _D
    return _D(registry_url, os.path.join(ROOT, "schemas"))


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def get_json(url, timeout=5, auth=None):
    req = urllib.request.Request(url)
    if url.startswith(API) and API_KEY:
        req.add_header("X-API-Key", API_KEY)
    if auth:
        import base64
        req.add_header("Authorization", "Basic " + base64.b64encode(auth.encode()).decode())
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def http_status(url, timeout=5):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


def influx(q):
    url = f"{INFLUX}/query?" + urllib.parse.urlencode({"db": "flink_sink", "q": q, "epoch": "ms"})
    rows = []
    for res in get_json(url).get("results", []):
        for s in res.get("series", []):
            for v in s["values"]:
                rows.append({**s.get("tags", {}), **dict(zip(s["columns"], v, strict=True))})
    return rows


def prom_vector(expr, label):
    """{label value: float} for an instant vector, or None if it is empty."""
    url = f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    res = get_json(url)["data"]["result"]
    return {r["metric"].get(label): float(r["value"][1]) for r in res} or None


def prom(expr):
    url = f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    res = get_json(url)["data"]["result"]
    return sum(float(r["value"][1]) for r in res) if res else None


def dlq_since(wall_ms, reason):
    """Dead letters with this reason written at or after wall_ms. Reads up to the end offsets
    taken when called: the DLQ keeps receiving records (injected malformed events), so
    reading until the topic goes quiet would never return."""
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False)
    parts = [TopicPartition("stress-dlq", p) for p in sorted(c.partitions_for_topic("stress-dlq") or [])]
    c.assign(parts)
    start = c.offsets_for_times({tp: int(wall_ms) for tp in parts})
    end = c.end_offsets(parts)
    found = []
    for tp in parts:
        if start.get(tp) is None:
            continue
        c.seek(tp, start[tp].offset)
        while c.position(tp) < end[tp]:
            for msg in c.poll(timeout_ms=1000, max_records=500).get(tp, []):
                if msg.offset >= end[tp]:
                    break
                d = json.loads(msg.value)
                if d.get("reason") == reason:
                    found.append(d)
    c.close()
    return found


def wait_for(what, fn, timeout_s, every_s=3):
    deadline = time.time() + timeout_s
    last_err = None
    while time.time() < deadline:
        try:
            v = fn()
            if v:
                log(f"ok: {what}")
                return v
        except Exception as e:  # service not up yet
            last_err = e
        time.sleep(every_s)
    fail(f"timed out after {timeout_s}s waiting for {what} (last error: {last_err})")


def running_job():
    jobs = get_json(f"{FLINK}/jobs/overview")["jobs"]
    return next((j for j in jobs if j["state"] == "RUNNING"), None)


def compose(*args):
    log("docker compose " + " ".join(args))
    subprocess.run(["docker", "compose", *args], check=True)


def compose_output(*args):
    return subprocess.run(["docker", "compose", *args], check=True, capture_output=True, text=True).stdout


def fail(msg):
    print(f"\nFAIL: {msg}", file=sys.stderr, flush=True)
    sys.exit(1)


def run_source():
    """Where this result came from, so the README can cite it (GitHub Actions sets these)."""
    run_id, repo = os.environ.get("GITHUB_RUN_ID"), os.environ.get("GITHUB_REPOSITORY")
    if not run_id or not repo:
        return {"kind": "local"}
    server = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
    return {"kind": "github-actions", "run_id": int(run_id), "commit": _head_commit(),
            "run_url": f"{server}/{repo}/actions/runs/{run_id}"}


def _head_commit():
    """On pull_request runs GITHUB_SHA is a temporary merge commit; report the PR head instead."""
    try:
        with open(os.environ["GITHUB_EVENT_PATH"], encoding="utf-8") as fh:
            return json.load(fh)["pull_request"]["head"]["sha"]
    except (KeyError, OSError, ValueError, TypeError):
        return os.environ.get("GITHUB_SHA", "")


# Event validation: the rules of schemas/data_contract.json, as EventValidator.java applies them
# (DataContractTest checks the Java side against the same file).
with open(os.path.join(ROOT, "schemas", "data_contract.json"), encoding="utf-8") as _fh:
    CONTRACT = json.load(_fh)
_FIELDS = CONTRACT["event"]["fields"]
NURSE_ID = re.compile(_FIELDS["id"]["pattern"])
SITE_ID = re.compile(_FIELDS["site"]["pattern"])
DEFAULT_SITE = _FIELDS["site"]["default"]
RANGES = {c: (_FIELDS[c]["min"], _FIELDS[c]["max"]) for c in ("X", "Y", "Z", "EDA", "HR", "TEMP")}


def parse_ts(s):
    base, _, frac = s.partition(".")
    frac = (frac + "000000")[:6]
    dt = datetime.strptime(f"{base}.{frac}", "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def valid_event(rec):
    """Same rules as EventValidator.java. Returns (id, event_time_ms) or None."""
    v = validated(rec)
    return (v[1], v[2]) if v else None


def validated(rec):
    """Same rules as EventValidator.java. Returns (site, id, event_time_ms) or None."""
    site = rec.get("site")
    if site is not None and not SITE_ID.match(site):
        return None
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
    return site or DEFAULT_SITE, rec["id"], ts
