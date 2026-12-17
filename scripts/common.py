"""Small helpers shared by the end-to-end scripts (stdlib + kafka-python + avro only)."""
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request

API = "http://localhost:8000"
FLINK = "http://localhost:8081"
INFLUX = "http://localhost:8086"
PROMETHEUS = "http://localhost:9090"
GRAFANA = "http://localhost:3000"
KAFKA = "localhost:29092"


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def get_json(url, timeout=5, auth=None):
    req = urllib.request.Request(url)
    if auth:
        import base64
        req.add_header("Authorization", "Basic " + base64.b64encode(auth.encode()).decode())
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def influx(q):
    url = f"{INFLUX}/query?" + urllib.parse.urlencode({"db": "flink_sink", "q": q, "epoch": "ms"})
    rows = []
    for res in get_json(url).get("results", []):
        for s in res.get("series", []):
            for v in s["values"]:
                rows.append({**s.get("tags", {}), **dict(zip(s["columns"], v))})
    return rows


def prom(expr):
    url = f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    res = get_json(url)["data"]["result"]
    return sum(float(r["value"][1]) for r in res) if res else None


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


def fail(msg):
    print(f"\nFAIL: {msg}", file=sys.stderr, flush=True)
    sys.exit(1)
