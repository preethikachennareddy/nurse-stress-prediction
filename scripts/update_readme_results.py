"""Rewrite the results block in README.md from the generated reports.

    python scripts/update_readme_results.py          # rewrite the block
    python scripts/update_readme_results.py --check  # exit 1 if the block is stale (CI)

Sources (nothing in the block is typed by hand):
    reports/results.json              written by `python -m stress_ml.train`
    reports/checkpoint_recovery.json  written by scripts/checkpoint_recovery_test.py
    reports/e2e_latency.json          written by scripts/integration_test.py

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
        f"{c['unexpected_windows']} unexpected. Source: [`{src}`]({src}) ({where}).",
    ]


def render(results: Optional[dict], recovery: Optional[dict], latency: Optional[dict] = None,
           results_src: str = "reports/results.json",
           recovery_src: str = "reports/checkpoint_recovery.json",
           latency_src: str = "reports/e2e_latency.json") -> str:
    body = [
        START,
        "<!-- Generated by scripts/update_readme_results.py. Do not edit by hand; CI fails if it is stale. -->",
        "## Results",
        "",
        *model_section(results, results_src),
        "",
        *latency_section(latency, latency_src),
        "",
        *recovery_section(recovery, recovery_src),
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
    args = ap.parse_args(argv)

    with open(args.readme, encoding="utf-8") as fh:
        current = fh.read()
    block = render(_load(args.results), _load(args.recovery), _load(args.latency),
                   _rel(args.results), _rel(args.recovery), _rel(args.latency))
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
