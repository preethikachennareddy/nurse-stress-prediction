"""
Kubernetes smoke test: the Helm chart in kind, Flink run by the Flink Kubernetes Operator.

    deploy/kind/up.sh && python scripts/k8s_smoke_test.py

Checks, in order:
  1. The operator reports the FlinkDeployment STABLE with the job RUNNING.
  2. API: /health open, /v1/model needs the key (the chart installs with anonymous reads off).
  3. Scored windows reach InfluxDB from both sites, with the API's model version, and the
     job completes checkpoints; malformed replay events reach stress-dlq.
  4. TaskManager pod deleted: Flink gets a new one from Kubernetes, the job runs again and
     new windows are written.
  5. JobManager pod deleted: with Kubernetes HA the new JobManager resumes the same job from
     its latest checkpoint (same job id, restored checkpoint reported), and windows keep coming.
Writes reports/k8s_smoke.json.
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from common import ROOT, fail, log, run_source  # noqa: E402

NS = os.getenv("NS", "nurse-stress")
OPS_KEY = os.getenv("K8S_OPS_KEY", "ci-ops-key")
JOB = "stress-job"
OUT = os.path.join(ROOT, "reports", "k8s_smoke.json")


def kubectl(*args, check=True):
    r = subprocess.run(["kubectl", "-n", NS, *args], capture_output=True, text=True, timeout=120)
    if check and r.returncode != 0:
        fail(f"kubectl {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout


def wait(what, fn, timeout_s, every=3):
    deadline, last = time.time() + timeout_s, None
    while time.time() < deadline:
        try:
            v = fn()
            if v:
                log(f"ok: {what}")
                return v
        except Exception as e:  # services restarting
            last = e
        time.sleep(every)
    fail(f"timed out after {timeout_s}s waiting for {what} (last error: {last})")


class Forward:
    """kubectl port-forward to a service, restarted when its pod goes away."""

    def __init__(self, svc, port):
        self.svc, self.port, self.proc = svc, port, None
        self.local = self._free_port()

    @staticmethod
    def _free_port():
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    def url(self):
        if self.proc is None or self.proc.poll() is not None:
            self.proc = subprocess.Popen(["kubectl", "-n", NS, "port-forward", f"svc/{self.svc}",
                                          f"{self.local}:{self.port}"], stdout=subprocess.DEVNULL,
                                         stderr=subprocess.DEVNULL)
            for _ in range(50):
                with socket.socket() as s:
                    if s.connect_ex(("127.0.0.1", self.local)) == 0:
                        break
                time.sleep(0.2)
        return f"http://127.0.0.1:{self.local}"

    def restart(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(5)
        self.proc = None

    def get(self, path, headers=None):
        try:
            req = urllib.request.Request(self.url() + path, headers=headers or {})
            with urllib.request.urlopen(req, timeout=10) as r:
                return r.status, json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            return e.code, None
        except (urllib.error.URLError, ConnectionError, OSError):
            self.restart()  # the pod behind the forward is gone
            raise


def deployment_status():
    s = json.loads(kubectl("get", "flinkdeployment", JOB, "-o", "json")).get("status", {})
    return s.get("lifecycleState"), (s.get("jobStatus") or {}).get("state"), (s.get("jobStatus") or {}).get("jobId")


def pods(component):
    out = json.loads(kubectl("get", "pods", "-l", f"app={JOB},component={component}", "-o", "json"))
    return [p["metadata"]["name"] for p in out["items"] if not p["metadata"].get("deletionTimestamp")
            and p["status"].get("phase") == "Running"]


def main():
    t0 = time.time()
    influx, api, rest = Forward("influxdb", 8086), Forward("stress-api", 5000), Forward(f"{JOB}-rest", 8081)

    def q(sql):
        code, body = influx.get("/query?" + urllib.parse.urlencode({"db": "flink_sink", "q": sql, "epoch": "ms"}))
        series = ((body or {}).get("results") or [{}])[0].get("series") or []
        return [dict(zip(s["columns"], v, strict=True)) | (s.get("tags") or {}) for s in series for v in s["values"]]

    try:
        # 1. operator status
        wait("FlinkDeployment STABLE and job RUNNING",
             lambda: deployment_status()[:2] == ("STABLE", "RUNNING"), 600, every=5)
        running_s = round(time.time() - t0, 1)
        job_id = deployment_status()[2]

        # 2. API
        code, health = wait("API /health", lambda: (lambda r: r if r[0] == 200 else None)(api.get("/health")), 120)
        if api.get("/v1/model")[0] != 401:
            fail("/v1/model answered without a key: the chart should install with anonymous reads off")
        code, model = api.get("/v1/model", {"X-API-Key": OPS_KEY})
        if code != 200:
            fail(f"/v1/model with the ops key: HTTP {code}")

        # 3. windows, checkpoints, dead letters
        def scored():
            rows = q('SELECT count("n_events") FROM stress_predictions GROUP BY "site", "id"')
            return rows if {r["site"] for r in rows} >= {"ward-a", "ward-b"} else None
        rows = wait("scored windows from both sites in InfluxDB", scored, 300)
        first_point_s = round(time.time() - t0, 1)
        versions = {r["model_version"] for r in q('SELECT "model_version" FROM stress_predictions LIMIT 50')}
        if versions != {model["model_version"]}:
            fail(f"windows scored by {versions}, the API serves {model['model_version']}")
        cps = wait("2 completed checkpoints", lambda: (lambda c: c if c and c["counts"]["completed"] >= 2 else None)(
            rest.get(f"/jobs/{job_id}/checkpoints")[1]), 180)
        dlq = kubectl("exec", "kafka-0", "--", "kafka-get-offsets", "--bootstrap-server", "localhost:9092",
                      "--topic", "stress-dlq")
        dead_letters = sum(int(line.rsplit(":", 1)[1]) for line in dlq.split() if line.count(":") == 2)
        if dead_letters == 0:
            fail("no dead letters, but the replay sends 1% malformed events")

        def total():
            return sum(r["count"] for r in q('SELECT count("n_events") FROM stress_predictions'))

        def running_since(t_ms):
            """The job is RUNNING and got there after t_ms (i.e. it went through a restart)."""
            body = rest.get(f"/jobs/{job_id}")[1] or {}
            return body.get("state") == "RUNNING" and (body.get("timestamps") or {}).get("RUNNING", 0) > t_ms

        # 4. TaskManager pod deleted: the job must restart, then write windows it had not written.
        tms = pods("taskmanager")
        t_kill = time.time()
        kubectl("delete", "pod", *tms, "--wait=false")
        wait("a new TaskManager pod", lambda: set(pods("taskmanager")) - set(tms), 240)
        wait("job restarted and RUNNING after the TaskManager loss", lambda: running_since(t_kill * 1000), 240)
        after_restart = total()
        wait("new windows after the TaskManager loss", lambda: total() > after_restart, 300)
        tm_recovery_s = round(time.time() - t_kill, 1)

        # 5. JobManager pod deleted (Kubernetes HA)
        jms = pods("jobmanager")
        t_kill = time.time()
        kubectl("delete", "pod", *jms, "--wait=false")
        rest.restart()
        wait("a new JobManager pod", lambda: set(pods("jobmanager")) - set(jms), 240)
        job = wait("the same job RUNNING on the new JobManager",
                   lambda: (lambda b: b if b and b.get("state") == "RUNNING" else None)(rest.get(f"/jobs/{job_id}")[1]),
                   300)
        restored = wait("a checkpoint restored by the new JobManager",
                        lambda: (rest.get(f"/jobs/{job_id}/checkpoints")[1].get("latest") or {}).get("restored"), 180)
        after_restart = total()
        wait("new windows after the JobManager loss", lambda: total() > after_restart, 300)
        jm_recovery_s = round(time.time() - t_kill, 1)
        wait("the operator reports the job RUNNING again",
             lambda: deployment_status()[:2] == ("STABLE", "RUNNING"), 300, every=5)
        lifecycle, state, job_id_after = deployment_status()
        if job_id_after != job_id:
            fail(f"job id changed {job_id} -> {job_id_after}: the job restarted from scratch, not from HA state")

        result = {
            "checked_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
            "source": run_source(),
            "passed": True,
            "kubernetes": json.loads(subprocess.run(["kubectl", "version", "-o", "json"], capture_output=True,
                                                    text=True).stdout or "{}").get("serverVersion", {}).get("gitVersion"),
            "operator_lifecycle": lifecycle,
            "job_state": state,
            "seconds_to_job_running": running_s,
            "seconds_to_first_windows": first_point_s,
            "nurses_scored_at_first_check": len(rows),
            "windows_scored": total(),
            "sites_scored": sorted({r["site"] for r in rows}),
            "model_version": model["model_version"],
            "checkpoints_completed": cps["counts"]["completed"],
            "dead_letters": dead_letters,
            "taskmanager_pod_deleted": {"seconds_to_new_windows": tm_recovery_s},
            "jobmanager_pod_deleted": {"seconds_to_new_windows": jm_recovery_s, "same_job_id": True,
                                       "restored_checkpoint_id": restored.get("id"),
                                       "job_state": job["state"]},
            "seconds_total": round(time.time() - t0, 1),
        }
    finally:
        for f in (influx, api, rest):
            f.restart()
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2)
        fh.write("\n")
    log(json.dumps(result, indent=2))
    log("KUBERNETES SMOKE TEST PASSED")


if __name__ == "__main__":
    main()
