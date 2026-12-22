"""Rewrite the results block in README.md from the generated reports.

    python scripts/update_readme_results.py          # rewrite the block
    python scripts/update_readme_results.py --check  # exit 1 if the block is stale (CI)

Sources (nothing in the block is typed by hand):
    reports/results.json              written by `python -m stress_ml.train`
    reports/checkpoint_recovery.json  written by scripts/checkpoint_recovery_test.py
    reports/runbook_drills.json       written by scripts/runbook_drills.py
    reports/model_lifecycle.json      written by scripts/model_lifecycle_test.py
    reports/schema_evolution.json     written by scripts/schema_evolution_test.py
    reports/coverage.json             written by scripts/coverage_summary.py (from one CI run)
    reports/backfill.json             written by scripts/backfill_test.py
    reports/k8s_smoke.json            written by scripts/k8s_smoke_test.py (CI job "kubernetes")
    reports/e2e_latency.json          written by scripts/integration_test.py
    reports/baseline_experiment.json  written by `python -m stress_ml.baseline` (or the full training run)
    reports/benchmark.json            written by scripts/benchmark.py

If a source file is missing, the block says so with a TODO instead of showing numbers.
Stdlib only, so it runs anywhere.
"""
from __future__ import annotations

import argparse
import difflib
import json
import os
import sys
from typing import Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
START = "<!-- RESULTS:START -->"
END = "<!-- RESULTS:END -->"

MODEL_NAMES = {"lightgbm": "LightGBM", "cnn_1d": "1D-CNN (PyTorch)", "random_forest": "Random Forest",
               "majority_class": "Majority class (baseline)"}
MODEL_ORDER = ("lightgbm", "cnn_1d", "random_forest", "majority_class")
SERVED = "lightgbm"  # the Flink job scores windows with this model (see README, design notes)
SIGNAL_NAMES = {"EDA": "EDA (skin conductance)", "HR": "heart rate", "TEMP": "skin temperature",
                "ACC": "movement (accelerometer)"}


def _load(path: str) -> Optional[dict]:
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def _rel(path: str) -> str:
    return os.path.relpath(path, ROOT).replace(os.sep, "/")


def model_section(r: Optional[dict], src: str) -> list:
    if r is None:
        return [
            f"> **TODO:** no `{src}` yet. It is written by the real training run "
            "(`cd ml_model && python -m stress_ml.train --data /path/to/merged_data.csv`), which needs the "
            "labelled dataset and runs locally. Until it is committed, the served model is a placeholder "
            "trained on synthetic data, and no model scores are shown here.",
        ]
    lines = []
    if r["dataset"].get("synthetic"):
        lines += ["> **Synthetic data.** These numbers come from generated data and only show that the "
                  "pipeline runs. They say nothing about stress detection.", ""]
    n_nurses = len(r["dataset"]["nurses"])
    w = r["deploy_window_seconds"]
    n_windows = r["window_ablation"].get(str(w), {}).get("windows")
    windows_txt = f", {n_windows:,} windows" if n_windows else ""
    lines += [
        f"Every model score is on **nurses the model never saw** ({r['cv']} cross-validation, "
        f"{n_nurses} nurses{windows_txt}). Source: [`{src}`]({src}), model `{r['model_version']}`.",
        "",
        "| Same LightGBM on raw 32 Hz rows, evaluated two ways | Macro-F1 |",
        "|---|---|",
        f"| Random row split (the original setup, leaks near-duplicate rows) | "
        f"{r['row_level']['random_split']['macro_f1']:.3f} |",
        f"| Held-out nurses | {r['row_level']['nurse_split']['macro_f1']:.3f} |",
        "",
        f"| Model, {w} s windows, held-out nurses | Macro-F1 | Balanced accuracy | Per-nurse macro-F1 (mean ± std) |",
        "|---|---|---|---|",
    ]
    models = r["models"]
    for name in MODEL_ORDER:
        if name not in models:
            continue
        m = models[name]
        label = MODEL_NAMES.get(name, name) + (" **(served)**" if name == SERVED else "")
        lines.append(f"| {label} | {m['macro_f1']:.3f} | {m['balanced_accuracy']:.3f} | "
                     f"{m['per_nurse_macro_f1_mean']:.3f} ± {m['per_nurse_macro_f1_std']:.3f} |")
    if "calibration" in r and "alerts" in r:
        c, a = r["calibration"], r["alerts"]
        chosen = c["methods"].get(c["chosen"], c["uncalibrated"])
        n, d = a["nested_held_out"], a["deployed"]

        def pct(v):
            return "n/a" if v is None else f"{v:.0%}"

        def num(v, unit=""):
            return "n/a" if v is None else f"{v:.2f}{unit}" if not unit else f"{v:.0f}{unit}"
        lines += [
            "",
            f"Calibration ({c['chosen']}, nested by nurse): P(high stress) Brier {c['uncalibrated']['brier_high']:.4f} "
            f"→ {chosen['brier_high']:.4f}, ECE {c['uncalibrated']['ece_high']:.4f} → {chosen['ece_high']:.4f}.",
            "",
            f"Alerts (P(high) ≥ {d['threshold_on']} for {d['k_on']} windows, off below {d['threshold_off']}; "
            f"chosen per held-out nurse on the other nurses): {num(n['alerts_per_nurse_hour'])} alerts per "
            f"nurse-hour, {pct(n['episode_recall'])} of high-stress episodes caught, {pct(n['alert_precision'])} "
            f"of alerts during a real episode, median time to alert {num(n['time_to_alert_median_s'], ' s')}.",
        ]
    signals = sorted(r["importance"]["permutation_by_signal"].items(), key=lambda kv: -kv[1])[:3]
    lines += [
        "",
        f"Deployed window: **{w} s**. Top 3 signals (drop in held-out macro-F1 when the signal is "
        "shuffled): " + ", ".join(f"{SIGNAL_NAMES.get(k, k)} {v:.3f}" for k, v in signals) + ".",
    ]
    return lines


def _where(d: dict) -> str:
    source = d.get("source") or {}
    if source.get("run_url"):
        return f"[CI run {source['run_id']}]({source['run_url']}), commit `{source['commit'][:7]}`"
    return f"local run, {d['checked_at'][:10]}"


def baseline_section(b: Optional[dict], src: str) -> list:
    if b is None:
        return [f"**Personalised baselines (experiment):** TODO: no `{src}` yet. It needs the labelled "
                "dataset: `cd ml_model && python -m stress_ml.baseline --data /path/to/merged_data.csv`."]
    d = b["decision"]
    r = b["by_warmup_minutes"][str(b["preregistered_warmup_minutes"])]
    best = d["best_feature_set"]
    synth = " **Synthetic data, not a real result.**" if b.get("synthetic_data") else ""
    verdict = "adopted" if d["adopt"] else "not adopted (negative result)"
    return [
        f"**Personalised baselines (experiment, {verdict}):**{synth} features as z-scores against each nurse's "
        f"running baseline from earlier windows only, {b['preregistered_warmup_minutes']} min warm-up: "
        f"held-out macro-F1 {r[best]['macro_f1']:.3f} ({best}) vs {r['absolute']['macro_f1']:.3f} (absolute), "
        f"better for {d['nurses_improved']}/{d['nurses']} nurses. Rule fixed in advance: {d['rule']}. "
        f"Source: [`{src}`]({src}); details in [`reports/model_report.md`](reports/model_report.md).",
    ]


def latency_section(d: Optional[dict], src: str) -> list:
    if d is None:
        return [f"**End-to-end latency:** TODO: no `{src}` yet. It is written by "
                "`python scripts/integration_test.py` against the running stack."]
    speed = d["replay_speed"]
    speed_txt = "real time" if speed == 1 else f"{speed:g}x real time"
    return [
        f"**End-to-end latency (steady state):** p50 {d['p50_ms'] / 1000:.1f} s, p95 {d['p95_ms'] / 1000:.1f} s, "
        f"max {d['max_ms'] / 1000:.1f} s over {d['windows']} windows of {d['window_seconds']} s, replayed at "
        f"{speed_txt}; measured from the Kafka timestamp of a window's newest event to its prediction reaching "
        f"InfluxDB, after dropping the first {d['warmup_windows_per_nurse']} windows per nurse (startup backlog). "
        f"Source: [`{src}`]({src}) ({_where(d)}).",
    ]


def throughput_section(b: Optional[dict], src: str) -> list:
    if not b or not b.get("runs"):
        return [f"**Throughput:** TODO: no `{src}` yet. Run `python scripts/benchmark.py` "
                "(or the on-demand *Benchmark* workflow)."]
    label = b.get("readme_run") or list(b["runs"])[-1]
    run = b["runs"][label]

    def kept_up(c):
        return min(c["kafka_events_per_s"], c["flink_events_per_s"]) >= 0.99 * c["offered_events_per_s"]
    ok = [c for c in run["configs"] if kept_up(c)]
    if not ok:
        return [f"**Throughput ({label}):** no config kept up with its offered load. "
                f"See [`docs/benchmarks.md`](docs/benchmarks.md)."]
    top = max(ok, key=lambda c: (c["offered_events_per_s"], -c["parallelism"]))
    m = run["machine"]
    source = m.get("source") or {}
    where = (f"[CI run {source['run_id']}]({source['run_url']})" if source.get("run_url")
             else f"local run, {run['started_at'][:10]}")
    return [
        f"**Throughput ({label}):** highest load measured that the pipeline kept up with: "
        f"{top['offered_events_per_s']:,} events/s ({top['virtual_nurses']} virtual nurses, "
        f"LOAD_MULTIPLIER {top['load_multiplier']}, Flink parallelism {top['parallelism']}), "
        f"{top['flink_events_per_s']:,.0f} events/s through Flink, {top['windows_per_s']:.1f} predictions/s, "
        f"p95 latency {top['e2e_latency_p95_ms'] / 1000:.1f} s at real-time replay, everything on one machine with "
        f"{m.get('cpus')} CPUs. Source: [`{src}`]({src}) ({where}); bottleneck analysis in "
        f"[`docs/benchmarks.md`](docs/benchmarks.md).",
    ]


def recovery_section(c: Optional[dict], src: str) -> list:
    if c is None:
        return [f"**Recovery test:** TODO: no `{src}` yet. Run `python scripts/checkpoint_recovery_test.py` "
                "against the running stack."]
    verdict = "passed" if c["passed"] else "**FAILED**"
    where = _where(c)
    return [
        f"**Recovery test ({verdict}):** TaskManager SIGKILLed mid-stream and kept down "
        f"{c['taskmanager_down_seconds']} s; the job restored from checkpoint #{c['restored_checkpoint_id']} "
        f"{c['kill_to_restored_seconds']} s after the kill. {c['windows_compared']} windows / "
        f"{c['events_in_compared_windows']:,} events checked against ground truth rebuilt from Kafka: "
        f"{c['missing_windows']} missing, {c['count_mismatches']} mismatched, "
        f"{c['unexpected_windows']} unexpected"
        + (f" ({c['dead_lettered_windows']} more windows were dead-lettered by an earlier drill and are "
           "accounted for)" if c.get("dead_lettered_windows") else "")
        + f". Source: [`{src}`]({src}) ({where}).",
    ]


def drills_section(d: Optional[dict], src: str) -> list:
    if d is None:
        return [f"**Runbook drills:** TODO: no `{src}` yet. Run `python scripts/runbook_drills.py` "
                "against the running stack."]
    by = {x["drill"]: x for x in d.get("drills", [])}
    verdict = "passed" if by and all(x["passed"] for x in by.values()) else "**FAILED**"
    parts = []
    if "api-down" in by:
        a = by["api-down"]
        parts.append(f"prediction API stopped for {a['down_seconds']} s: the job kept running "
                     f"({a['job_exceptions_during_drill']} exceptions), "
                     f"{a['windows_to_dlq_as_prediction_failed']} windows went to the DLQ as `prediction_failed`, "
                     f"and scoring resumed {a['seconds_from_api_start_to_new_prediction']} s after the API was back")
    if "kafka-restart" in by:
        k = by["kafka-restart"]
        parts.append(f"Kafka broker restarted: predictions resumed {k['seconds_from_restart_to_new_prediction']} s "
                     f"later with no manual step ({'same job' if k['same_job'] else 'job restarted'})")
    return [f"**Runbook drills ({verdict}):** " + "; ".join(parts) + f". Source: [`{src}`]({src}) ({_where(d)})."]


def lifecycle_section(d: Optional[dict], src: str) -> list:
    if d is None:
        return [f"**Model lifecycle:** TODO: no `{src}` yet. Run `python scripts/model_lifecycle_test.py` "
                "against the running stack."]
    verdict = "passed" if d["passed"] else "**FAILED**"
    return [
        f"**Model lifecycle ({verdict}):** a registry version promoted to challenger was shadow-scoring "
        f"{d['seconds_promote_to_challenger_loaded']} s later ({d['shadow_windows']} windows compared, "
        f"agreement {d['shadow_agreement']:.0%} between two synthetic placeholders); a model with another window "
        f"size was refused while the old one kept serving; promoted to champion it was answering in "
        f"{d['seconds_promote_to_champion_serving']} s and rolled back in {d['seconds_rollback_to_serving']} s, "
        f"with no API or Flink restart. Source: [`{src}`]({src}) ({_where(d)}).",
    ]


def schema_section(d: Optional[dict], src: str) -> list:
    if d is None:
        return [f"**Schema evolution:** TODO: no `{src}` yet. Run `PRODUCER_SCHEMA_VERSIONS=2,3 docker compose up -d` "
                "and `python scripts/schema_evolution_test.py`."]
    verdict = "passed" if d["passed"] else "**FAILED**"
    by = d["producer_schema_by_nurse"]
    dec = d["events_decoded_by_writer_schema"]
    bat = d["windows_with_battery_min"]
    decoded = ", ".join(f"{int(dec[v]):,} from {v}" for v in sorted(set(by.values())) if v in dec)
    batt = "; ".join(f"{n} ({v}): {bat.get(n, 0)} windows" for n, v in sorted(by.items()))
    return [
        f"**Schema evolution ({verdict}):** the registry holds versions {d['registry_versions']} of "
        f"`{d['subject']}` under {d['compatibility']} and refused a change that adds a required field; two "
        f"producers on different versions ran at once and Flink decoded both ({decoded} events); "
        f"`battery_min` reached InfluxDB only for the nurse whose producer writes v3 ({batt}); an unknown "
        f"schema id and a truncated framed record went to the DLQ with no job restart. `battery_level` is "
        f"simulated. Source: [`{src}`]({src}) ({_where(d)}).",
    ]


def coverage_section(d: Optional[dict], src: str) -> list:
    from coverage_summary import badge
    if d is None:
        return [f"{badge('Python', None)} {badge('Java', None)} TODO: no `{src}` yet "
                "(`make coverage`)."]
    py, jv = d.get("python"), d.get("java")
    parts = []
    if py:
        parts.append(f"Python {py['line_percent']}% of {py['lines']:,} lines")
    if jv:
        parts.append(f"Java {jv['line_percent']}% of {jv['lines']:,} lines ({jv['branch_percent']}% of branches)")
    return [f"{badge('Python', py['line_percent'] if py else None)} {badge('Java', jv['line_percent'] if jv else None)}",
            "",
            f"Unit-test line coverage: {'; '.join(parts)}. The end-to-end scripts are not counted (they run "
            f"against the live stack). Source: [`{src}`]({src}) ({_where(d)})."]


def backfill_section(d: Optional[dict], src: str) -> list:
    if d is None:
        return [f"**Backfill:** TODO: no `{src}` yet. Run `python scripts/backfill_test.py` against the running stack."]
    verdict = "passed" if d["passed"] else "**FAILED**"
    lw, r1, r2 = d["late_window"], d["run1"], d["run2"]
    written = sum(v for k, v in r1["outcome"].items() if k.startswith("written"))
    return [
        f"**Backfill ({verdict}):** a window Flink had scored with {lw['n_events_flink']} events got "
        f"{lw['late_events']} more after the allowed lateness; the backfill rebuilt it from Kafka with all "
        f"{lw['n_events_after_backfill']} (one point, not two), and filled the "
        f"{d['prediction_failed_windows_filled']} of {d['prediction_failed_windows']} windows the API-down drill "
        f"had dead-lettered. First run: {written} windows written in {r1['seconds']} s; second run: "
        f"{r2['windows_written']} written (idempotent). Source: [`{src}`]({src}) ({_where(d)}).",
    ]


def k8s_section(d: Optional[dict], src: str) -> list:
    if d is None:
        return [f"**Kubernetes:** TODO: no `{src}` yet. CI job `kubernetes` writes it "
                "(`deploy/kind/up.sh && python scripts/k8s_smoke_test.py`)."]
    verdict = "passed" if d["passed"] else "**FAILED**"
    tm, jm = d["taskmanager_pod_deleted"], d["jobmanager_pod_deleted"]
    return [
        f"**Kubernetes ({verdict}):** Helm chart plus the Flink Kubernetes Operator in kind ({d['kubernetes']}): "
        f"job RUNNING {d['seconds_to_job_running']} s after the smoke test started, windows from "
        f"both sites ({', '.join(d['sites_scored'])}), {d['checkpoints_completed']} checkpoints, "
        f"{d['windows_scored']} windows in all. "
        f"TaskManager pod deleted: job restarted, new windows {tm['seconds_to_new_windows']} s after the delete. "
        f"JobManager pod deleted: "
        f"same job resumed from checkpoint {jm['restored_checkpoint_id']} (Kubernetes HA), new windows "
        f"{jm['seconds_to_new_windows']} s after the delete. Source: [`{src}`]({src}) ({_where(d)}).",
    ]


def render(results: Optional[dict], recovery: Optional[dict], latency: Optional[dict] = None,
           results_src: str = "reports/results.json",
           recovery_src: str = "reports/checkpoint_recovery.json",
           latency_src: str = "reports/e2e_latency.json",
           baseline: Optional[dict] = None,
           baseline_src: str = "reports/baseline_experiment.json",
           benchmark: Optional[dict] = None,
           benchmark_src: str = "reports/benchmark.json",
           drills: Optional[dict] = None,
           drills_src: str = "reports/runbook_drills.json",
           lifecycle: Optional[dict] = None,
           lifecycle_src: str = "reports/model_lifecycle.json",
           schema: Optional[dict] = None,
           schema_src: str = "reports/schema_evolution.json",
           coverage: Optional[dict] = None,
           coverage_src: str = "reports/coverage.json",
           backfill: Optional[dict] = None,
           backfill_src: str = "reports/backfill.json",
           k8s: Optional[dict] = None,
           k8s_src: str = "reports/k8s_smoke.json") -> str:
    body = [
        START,
        "<!-- Generated by scripts/update_readme_results.py. Do not edit by hand; CI fails if it is stale. -->",
        "## Results",
        "",
        *coverage_section(coverage, coverage_src),
        "",
        *model_section(results, results_src),
        "",
        *baseline_section(baseline, baseline_src),
        "",
        *latency_section(latency, latency_src),
        "",
        *throughput_section(benchmark, benchmark_src),
        "",
        *recovery_section(recovery, recovery_src),
        "",
        *drills_section(drills, drills_src),
        "",
        *lifecycle_section(lifecycle, lifecycle_src),
        "",
        *schema_section(schema, schema_src),
        "",
        *backfill_section(backfill, backfill_src),
        "",
        *k8s_section(k8s, k8s_src),
        END,
    ]
    return "\n".join(body)


def replace_block(readme: str, block: str) -> str:
    if readme.count(START) != 1 or readme.count(END) != 1 or readme.index(START) > readme.index(END):
        raise ValueError(f"README must contain exactly one {START} ... {END} block")
    head, rest = readme.split(START, 1)
    _, tail = rest.split(END, 1)
    return head + block + tail


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true", help="fail if README.md is out of date")
    ap.add_argument("--readme", default=os.path.join(ROOT, "README.md"))
    ap.add_argument("--results", default=os.path.join(ROOT, "reports", "results.json"))
    ap.add_argument("--recovery", default=os.path.join(ROOT, "reports", "checkpoint_recovery.json"))
    ap.add_argument("--latency", default=os.path.join(ROOT, "reports", "e2e_latency.json"))
    ap.add_argument("--baseline", default=os.path.join(ROOT, "reports", "baseline_experiment.json"))
    ap.add_argument("--benchmark", default=os.path.join(ROOT, "reports", "benchmark.json"))
    ap.add_argument("--drills", default=os.path.join(ROOT, "reports", "runbook_drills.json"))
    ap.add_argument("--lifecycle", default=os.path.join(ROOT, "reports", "model_lifecycle.json"))
    ap.add_argument("--schema", default=os.path.join(ROOT, "reports", "schema_evolution.json"))
    ap.add_argument("--coverage", default=os.path.join(ROOT, "reports", "coverage.json"))
    ap.add_argument("--backfill", default=os.path.join(ROOT, "reports", "backfill.json"))
    ap.add_argument("--k8s", default=os.path.join(ROOT, "reports", "k8s_smoke.json"))
    args = ap.parse_args(argv)

    with open(args.readme, encoding="utf-8") as fh:
        current = fh.read()
    block = render(_load(args.results), _load(args.recovery), _load(args.latency),
                   _rel(args.results), _rel(args.recovery), _rel(args.latency),
                   _load(args.baseline), _rel(args.baseline), _load(args.benchmark), _rel(args.benchmark),
                   _load(args.drills), _rel(args.drills), _load(args.lifecycle), _rel(args.lifecycle),
                   _load(args.schema), _rel(args.schema), _load(args.coverage), _rel(args.coverage),
                   _load(args.backfill), _rel(args.backfill),
                   _load(args.k8s), _rel(args.k8s))
    updated = replace_block(current, block)

    if args.check:
        if updated != current:
            sys.stdout.writelines(difflib.unified_diff(
                current.splitlines(True), updated.splitlines(True), "README.md", "README.md (expected)"))
            print("\nREADME results block is out of date. Run: python scripts/update_readme_results.py")
            return 1
        print("README results block is up to date")
        return 0
    if updated != current:
        with open(args.readme, "w", encoding="utf-8") as fh:
            fh.write(updated)
        print(f"updated {_rel(args.readme)}")
    else:
        print("README results block already up to date")
    return 0


if __name__ == "__main__":
    sys.exit(main())
