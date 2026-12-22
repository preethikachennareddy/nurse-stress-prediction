"""
Model lifecycle test against the running stack (CI runs it after the integration test).

    docker compose up -d && python scripts/model_lifecycle_test.py

Uses a throwaway MLflow registry (SQLite in a temp dir) with three versions:
  v1  the model baked into the API image (ml_model/artifacts)
  v2  a different model with the same contract (tests/fixtures/models/challenger)
  v3  v2 relabelled to 60 s windows, which breaks the contract of the running job

Steps, all with scripts/promote_model.py and without restarting anything:
  1. v2 -> challenger: the API loads it, scores every window in shadow, and reports the
     comparison in /v1/models and Prometheus; answers still come from the champion
  2. v3 -> challenger: refused (rejected_contract); v2 keeps scoring
  3. v2 -> champion: /v1/model switches, the API container was not restarted, and the
     same Flink job writes predictions tagged with v2's model_version to InfluxDB
  4. v1 -> champion (rollback), unset the challenger, remove the served champion copy:
     the API is back on its image model
Writes reports/model_lifecycle.json.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import API, FLINK, fail, get_json, influx, log, prom, run_source, running_job, wait_for  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "ml_model"))
import promote_model  # noqa: E402
from stress_ml import tracking  # noqa: E402

MODELS = os.path.join(ROOT, "models")
IMAGE = os.path.join(ROOT, "ml_model", "artifacts")
CHALLENGER = os.path.join(ROOT, "tests", "fixtures", "models", "challenger")
OUT = os.path.join(ROOT, "reports", "model_lifecycle.json")
SHADOW_WINDOWS = int(os.environ.get("LIFECYCLE_SHADOW_WINDOWS", "10"))


def api_started_at():
    cid = subprocess.run(["docker", "compose", "ps", "-q", "stress-prediction-service"], cwd=ROOT,
                         capture_output=True, text=True, check=True).stdout.strip()
    return subprocess.run(["docker", "inspect", "-f", "{{.State.StartedAt}}", cid], capture_output=True,
                          text=True, check=True).stdout.strip()


def models():
    return get_json(f"{API}/v1/models")


def timed_promote(alias, version, uri, check, what, timeout_s=60):
    t0 = time.time()
    promote_model.promote(alias, version, uri, MODELS)
    wait_for(what, lambda: check(models()), timeout_s, every_s=0.5)
    return round(time.time() - t0, 1)


def version_of(path):
    with open(os.path.join(path, "metadata.json"), encoding="utf-8") as fh:
        return json.load(fh)["model_version"]


def main():
    for alias in tracking.ALIASES:
        promote_model.uninstall(alias, MODELS)
    wait_for("API on its image model", lambda: models()["champion"]["source"] == "image"
             and models()["challenger"] is None, 60)
    job = running_job() or fail("no running Flink job")
    restarts0 = prom("max(flink_jobmanager_job_numRestarts)") or 0
    started0 = api_started_at()
    v_image, v_chal = version_of(IMAGE), version_of(CHALLENGER)

    tmp = tempfile.mkdtemp(prefix="lifecycle-")
    try:
        uri = f"sqlite:///{os.path.join(tmp, 'mlflow.db')}"
        broken = os.path.join(tmp, "wrong-window")
        shutil.copytree(CHALLENGER, broken)
        md = json.load(open(os.path.join(broken, "metadata.json")))
        md["window_seconds"], md["model_version"] = md["window_seconds"] * 2, "SYNTHETIC-challenger-wrong-window"
        json.dump(md, open(os.path.join(broken, "metadata.json"), "w"))
        _, v1 = tracking.register_model_dir(IMAGE, uri)
        _, v2 = tracking.register_model_dir(CHALLENGER, uri)
        _, v3 = tracking.register_model_dir(broken, uri)
        log(f"registered v{v1} {v_image}, v{v2} {v_chal}, v{v3} {md['model_version']}")

        # 1. Challenger in shadow
        s_chal = timed_promote("challenger", v2, uri,
                               lambda m: (m["challenger"] or {}).get("model_version") == v_chal,
                               "challenger loaded")
        shadow = wait_for(f">= {SHADOW_WINDOWS} windows scored in shadow",
                          lambda: (lambda s: s if s and s["windows"] >= SHADOW_WINDOWS else None)(models()["shadow"]),
                          300)
        if get_json(f"{API}/v1/model")["model_version"] != v_image:
            fail("the champion changed when a challenger was installed")
        wait_for("shadow metrics in Prometheus", lambda: (prom("sum(stress_shadow_predictions_total)") or 0) > 0, 60)
        log(f"shadow: {shadow['windows']} windows, agreement {shadow['agreement']}, "
            f"mean |dP(high)| {shadow['mean_abs_diff_p_high']}")

        # 2. Contract-breaking model is refused
        promote_model.promote("challenger", v3, uri, MODELS)
        refused = wait_for("contract-breaking model refused", lambda: next(
            (e for e in models()["events"] if e["result"] == "rejected_contract"
             and e["model_version"] == md["model_version"]), None), 60, every_s=0.5)
        if models()["challenger"]["model_version"] != v_chal:
            fail("the previous challenger stopped scoring after a refused reload")
        wait_for("refusal counted in Prometheus", lambda: (prom(
            'sum(stress_model_reloads_total{result="rejected_contract"})') or 0) > 0, 60)

        # 3. Promote to champion
        t_promote = time.time() * 1000
        s_champ = timed_promote("champion", v2, uri, lambda m: m["champion"]["model_version"] == v_chal
                                and m["champion"]["source"] == "registry", "challenger promoted to champion")
        if get_json(f"{API}/v1/model")["model_version"] != v_chal:
            fail("/v1/model does not show the promoted model")
        written = wait_for("predictions written with the promoted model", lambda: (lambda rows: int(
            rows[0]["count"]) if rows else 0)(influx(
                f"SELECT count(\"stress_level\") FROM stress_predictions WHERE \"model_version\" = '{v_chal}' "
                f"AND time > {int(t_promote) - 120_000}ms")), 240)

        # 4. Roll back and clean up
        s_back = timed_promote("champion", v1, uri, lambda m: m["champion"]["model_version"] == v_image,
                               "rolled back to v1")
        promote_model.main(["--mlflow-uri", uri, "--models-dir", MODELS, "--unset", "challenger"])
        promote_model.uninstall("champion", MODELS)
        wait_for("back on the image model", lambda: models()["champion"]["source"] == "image"
                 and models()["challenger"] is None, 60, every_s=0.5)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    if api_started_at() != started0:
        fail("the API container restarted during the test")
    after = running_job()
    if not after or after["jid"] != job["jid"] or (prom("max(flink_jobmanager_job_numRestarts)") or 0) != restarts0:
        fail("the Flink job restarted during the test")

    result = {
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": run_source(),
        "champion_before": v_image,
        "challenger": v_chal,
        "seconds_promote_to_challenger_loaded": s_chal,
        "shadow_windows": shadow["windows"],
        "shadow_agreement": shadow["agreement"],
        "shadow_mean_abs_diff_p_high": shadow["mean_abs_diff_p_high"],
        "contract_breaking_model_refused": True,
        "refusal_detail": refused["detail"],
        "seconds_promote_to_champion_serving": s_champ,
        "predictions_written_by_promoted_model": written,
        "seconds_rollback_to_serving": s_back,
        "api_restarted": False,
        "flink_job_restarted": False,
        "passed": True,
        "note": "Both models are placeholders trained on synthetic data: the agreement figure shows the "
                "mechanism, not the quality of either model.",
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(result, f, indent=2)
    log(json.dumps(result, indent=2))
    log("MODEL LIFECYCLE TEST PASSED")


if __name__ == "__main__":
    main()
