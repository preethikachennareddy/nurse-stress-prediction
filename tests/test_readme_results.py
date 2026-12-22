"""scripts/update_readme_results.py: the README results block is generated, never hand-typed."""
import copy
import importlib.util
import json
import os

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_spec = importlib.util.spec_from_file_location("update_readme_results",
                                               os.path.join(ROOT, "scripts", "update_readme_results.py"))
urr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(urr)


def _m(f1, bal, mean, std):
    return {"macro_f1": f1, "accuracy": 0.5, "balanced_accuracy": bal,
            "per_nurse_macro_f1_mean": mean, "per_nurse_macro_f1_std": std}


RESULTS = {
    "dataset": {"rows": 1000, "nurses": ["A", "B", "C"], "synthetic": False},
    "cv": "leave-one-nurse-out",
    "row_level": {"random_split": _m(0.9123, 0.9, 0.9, 0.0), "nurse_split": _m(0.4012, 0.4, 0.4, 0.1)},
    "window_ablation": {"30": {"windows": 4321, **_m(0.5, 0.5, 0.5, 0.1)}},
    "deploy_window_seconds": 30,
    "models": {"lightgbm": _m(0.5111, 0.5222, 0.4333, 0.1444), "random_forest": _m(0.48, 0.49, 0.41, 0.12),
               "majority_class": _m(0.2, 0.33, 0.2, 0.05), "cnn_1d": _m(0.45, 0.46, 0.40, 0.15)},
    "importance": {"permutation_by_signal": {"EDA": 0.031, "HR": 0.012, "TEMP": 0.054, "ACC": -0.002}},
    "model_version": "lgbm-w30-20261217-abcdef12",
}
LATENCY = {
    "checked_at": "2026-12-17T17:30:00+00:00", "window_seconds": 30, "replay_speed": 4.0,
    "warmup_windows_per_nurse": 2, "windows": 20, "p50_ms": 2950.0, "p95_ms": 3410.0, "max_ms": 3620.0,
    "source": {"kind": "github-actions", "run_id": 456, "commit": "abcdef123456",
               "run_url": "https://github.com/o/r/actions/runs/456"},
}
RECOVERY = {
    "checked_at": "2026-12-17T17:10:49+00:00", "window_seconds": 30, "valid_events_in_topic": 24621,
    "windows_compared": 26, "events_in_compared_windows": 23119, "missing_windows": 0, "count_mismatches": 0,
    "unexpected_windows": 0, "restored_checkpoint_id": 2, "taskmanager_down_seconds": 20,
    "kill_to_restored_seconds": 29.1, "passed": True,
    "source": {"kind": "github-actions", "run_id": 123, "commit": "9d839a6487a2",
               "run_url": "https://github.com/o/r/actions/runs/123"},
}


def _bench_config(mult, par, offered, kafka, flink, p95=6429.0):
    return {"load_multiplier": mult, "parallelism": par, "virtual_nurses": 2 * mult, "offered_events_per_s": offered,
            "kafka_events_per_s": kafka, "flink_events_per_s": flink, "windows_per_s": 2 * mult / 30,
            "e2e_latency_p95_ms": p95}


BENCHMARK = {"runs": {"after": {
    "started_at": "2026-12-22T05:00:00+00:00", "machine": {"cpus": 4, "source": {}},
    "configs": [_bench_config(100, 2, 6400, 6400, 6400), _bench_config(400, 4, 25600, 25600, 25599.9),
                _bench_config(400, 2, 25600, 25600.6, 25598.5),
                _bench_config(800, 2, 51200, 40000, 40000)],  # did not keep up: not the headline
}}}


def test_throughput_line_names_the_highest_load_that_kept_up():
    block = urr.render(None, None, None, benchmark=BENCHMARK)
    assert ("highest load measured that the pipeline kept up with: 25,600 events/s (800 virtual nurses, "
            "LOAD_MULTIPLIER 400, Flink parallelism 2), 25,598 events/s through Flink, 26.7 predictions/s, "
            "p95 latency 6.4 s") in block
    assert "4 CPUs" in block and "local run, 2026-12-22" in block and "51,200" not in block
    bad = {"runs": {"x": {**BENCHMARK["runs"]["after"], "configs": [_bench_config(800, 2, 51200, 40000, 40000)]}}}
    assert "no config kept up" in urr.render(None, None, None, benchmark=bad)


def test_renders_every_number_from_the_sources():
    block = urr.render(RESULTS, RECOVERY, LATENCY, baseline=_baseline(adopt=False), benchmark=BENCHMARK,
                       drills=DRILLS, lifecycle=LIFECYCLE, schema=SCHEMA, backfill=BACKFILL, k8s=K8S,
                       coverage={"checked_at": "2026-12-22T09:00:00+00:00", "source": {"kind": "local"}, "python": {"line_percent": 80.0, "lines": 10},
                                 "java": {"line_percent": 70.0, "lines": 10, "branch_percent": 60.0}})
    assert block.startswith(urr.START) and block.endswith(urr.END)
    assert "| Random row split (the original setup, leaks near-duplicate rows) | 0.912 |" in block
    assert "| Held-out nurses | 0.401 |" in block
    assert "| LightGBM **(served)** | 0.511 | 0.522 | 0.433 ± 0.144 |" in block
    assert "| 1D-CNN (PyTorch) | 0.450 | 0.460 | 0.400 ± 0.150 |" in block
    assert "4,321 windows" in block and "Deployed window: **30 s**" in block
    # Top 3 signals by permutation importance, in order; the 4th is left out.
    assert "skin temperature 0.054, EDA (skin conductance) 0.031, heart rate 0.012." in block
    assert "movement" not in block
    assert "restored from checkpoint #2 29.1 s after the kill" in block
    assert "26 windows / 23,119 events" in block and "0 missing, 0 mismatched, 0 unexpected" in block
    assert "[CI run 123](https://github.com/o/r/actions/runs/123), commit `9d839a6`" in block
    assert ("p50 3.0 s, p95 3.4 s, max 3.6 s over 20 windows of 30 s, replayed at 4x real time" in block)
    assert "first 2 windows per nurse" in block and "[CI run 456]" in block
    assert "TODO" not in block and "Synthetic" not in block


def test_missing_sources_give_a_todo_not_numbers():
    block = urr.render(None, None, None)
    assert block.count("TODO") == 13
    assert not any(ch.isdigit() for ch in block.split("TODO", 1)[1].split("python -m")[0])


def test_synthetic_results_and_failed_recovery_are_flagged():
    r = copy.deepcopy(RESULTS)
    r["dataset"]["synthetic"] = True
    c = {**RECOVERY, "passed": False, "missing_windows": 3, "source": {"kind": "local"}}
    block = urr.render(r, c)
    assert "**Synthetic data.**" in block
    assert "**FAILED**" in block and "3 missing" in block and "local run, 2026-12-17" in block


def test_check_fails_when_stale_and_passes_after_update(tmp_path, capsys):
    readme = tmp_path / "README.md"
    readme.write_text(f"# t\n\n{urr.START}\nold numbers\n{urr.END}\n\n## Rest\n")
    res, rec = tmp_path / "results.json", tmp_path / "rec.json"
    res.write_text(json.dumps(RESULTS))
    rec.write_text(json.dumps(RECOVERY))
    args = ["--readme", str(readme), "--results", str(res), "--recovery", str(rec),
            "--latency", str(tmp_path / "missing.json")]
    assert urr.main(["--check", *args]) == 1
    assert "out of date" in capsys.readouterr().out
    assert urr.main(args) == 0
    text = readme.read_text()
    assert "old numbers" not in text and "0.511" in text and text.endswith("\n\n## Rest\n")
    assert urr.main(["--check", *args]) == 0
    # A change in results.json makes the block stale again.
    RESULTS2 = copy.deepcopy(RESULTS)
    RESULTS2["models"]["lightgbm"]["macro_f1"] = 0.6
    res.write_text(json.dumps(RESULTS2))
    assert urr.main(["--check", *args]) == 1


@pytest.mark.parametrize("text", ["no markers", f"{urr.START} {urr.START} {urr.END}", f"{urr.END} {urr.START}"])
def test_rejects_malformed_markers(text):
    with pytest.raises(ValueError):
        urr.replace_block(text, "x")


def test_repo_readme_is_up_to_date():
    assert urr.main(["--check"]) == 0


def _baseline(adopt, synthetic=False):
    return {
        "preregistered_warmup_minutes": 30, "synthetic_data": synthetic,
        "by_warmup_minutes": {"30": {"absolute": {"macro_f1": 0.4012}, "relative": {"macro_f1": 0.3861},
                                     "absolute+relative": {"macro_f1": 0.3954}}},
        "decision": {"adopt": adopt, "best_feature_set": "absolute+relative", "nurses_improved": 6, "nurses": 15,
                     "rule": "gain >= 0.01 and more than half of nurses improve, at the pre-registered 30 min warm-up"},
    }


def test_baseline_line_reports_negative_results_plainly():
    block = urr.render(RESULTS, RECOVERY, LATENCY, baseline=_baseline(adopt=False))
    assert "**Personalised baselines (experiment, not adopted (negative result)):**" in block
    assert "held-out macro-F1 0.395 (absolute+relative) vs 0.401 (absolute), better for 6/15 nurses" in block
    assert "Synthetic" not in block
    assert "experiment, adopted" in urr.render(None, None, None, baseline=_baseline(adopt=True))
    assert "**Synthetic data, not a real result.**" in urr.render(
        None, None, None, baseline=_baseline(adopt=False, synthetic=True))
    assert "python -m stress_ml.baseline" in urr.render(None, None, None, baseline=None)


def test_calibration_and_alert_lines_come_from_results():
    r = copy.deepcopy(RESULTS)
    r["calibration"] = {"chosen": "temperature",
                        "uncalibrated": {"brier_high": 0.2011, "ece_high": 0.0912},
                        "methods": {"temperature": {"brier_high": 0.1844, "ece_high": 0.0231}}}
    r["alerts"] = {"deployed": {"threshold_on": 0.65, "threshold_off": 0.5, "k_on": 3},
                   "nested_held_out": {"alerts_per_nurse_hour": 0.4213, "episode_recall": 0.61,
                                       "alert_precision": 0.72, "time_to_alert_median_s": 90.0}}
    block = urr.render(r, None, None)
    assert "Calibration (temperature, nested by nurse): P(high stress) Brier 0.2011 → 0.1844, ECE 0.0912 → 0.0231." in block
    assert ("P(high) ≥ 0.65 for 3 windows, off below 0.5" in block and "0.42 alerts per nurse-hour" in block
            and "61% of high-stress episodes caught" in block and "72% of alerts" in block and "90 s" in block)
    r["alerts"]["nested_held_out"]["episode_recall"] = None
    assert "n/a of high-stress episodes" in urr.render(r, None, None)


DRILLS = {"checked_at": "2026-12-22T07:21:10+00:00", "source": {"kind": "local"}, "drills": [
    {"drill": "api-down", "down_seconds": 30, "job_stayed_running": True, "job_exceptions_during_drill": 0,
     "windows_to_dlq_as_prediction_failed": 8, "seconds_from_api_start_to_new_prediction": 6.0, "passed": True},
    {"drill": "kafka-restart", "same_job": True, "job_exceptions_total": 0,
     "seconds_from_restart_to_new_prediction": 12.0, "passed": True},
]}


def test_drill_line_comes_from_the_drill_report():
    block = urr.render(None, None, drills=DRILLS)
    assert "**Runbook drills (passed):** prediction API stopped for 30 s" in block
    assert "8 windows went to the DLQ as `prediction_failed`" in block and "resumed 6.0 s after" in block
    assert "Kafka broker restarted: predictions resumed 12.0 s later with no manual step (same job)" in block
    assert "local run, 2026-12-22" in block
    failed = copy.deepcopy(DRILLS)
    failed["drills"][1]["passed"] = False
    assert "**Runbook drills (**FAILED**):**" in urr.render(None, None, drills=failed)


def test_recovery_line_names_windows_dead_lettered_by_a_drill():
    block = urr.render(None, {**RECOVERY, "dead_lettered_windows": 8})
    assert "(8 more windows were dead-lettered by an earlier drill and are accounted for)" in block
    assert "dead-lettered" not in urr.render(None, RECOVERY)


SCHEMA = {"checked_at": "2026-12-22T08:34:43+00:00", "source": {"kind": "local"}, "passed": True,
          "subject": "stress-topic-value", "registry_versions": [1, 2, 3], "compatibility": "BACKWARD",
          "producer_schema_by_nurse": {"6D": "v2", "BG": "v3"},
          "events_decoded_by_writer_schema": {"v3": 7739.0, "v2": 7737.0},
          "windows_with_battery_min": {"6D": 0, "BG": 8}}
LIFECYCLE = {"checked_at": "2026-12-22T08:09:54+00:00", "source": {"kind": "local"}, "passed": True,
             "seconds_promote_to_challenger_loaded": 0.6, "shadow_windows": 10, "shadow_agreement": 1.0,
             "seconds_promote_to_champion_serving": 3.6, "seconds_rollback_to_serving": 2.1}


def test_lifecycle_line_comes_from_the_lifecycle_report():
    block = urr.render(None, None, lifecycle=LIFECYCLE)
    assert "**Model lifecycle (passed):**" in block and "shadow-scoring 0.6 s later (10 windows compared" in block
    assert "agreement 100% between two synthetic placeholders" in block
    assert "answering in 3.6 s and rolled back in 2.1 s" in block
    assert "**FAILED**" in urr.render(None, None, lifecycle={**LIFECYCLE, "passed": False})


def test_schema_line_comes_from_the_schema_report():
    block = urr.render(None, None, schema=SCHEMA)
    assert "versions [1, 2, 3] of `stress-topic-value` under BACKWARD" in block
    assert "Flink decoded both (7,737 from v2, 7,739 from v3 events)" in block
    assert "6D (v2): 0 windows; BG (v3): 8 windows" in block and "simulated" in block
    assert "**FAILED**" in urr.render(None, None, schema={**SCHEMA, "passed": False})


def test_coverage_badges_come_from_the_coverage_report():
    cov = {"checked_at": "2026-12-22T09:00:00+00:00", "source": {"kind": "local"}, "python": {"line_percent": 80.2, "lines": 3225},
           "java": {"line_percent": 77.3, "lines": 973, "branch_percent": 67.7}}
    block = urr.render(None, None, coverage=cov)
    assert "https://img.shields.io/badge/Python_coverage-80.2%25-green" in block
    assert "https://img.shields.io/badge/Java_coverage-77.3%25-yellow" in block
    assert "Python 80.2% of 3,225 lines; Java 77.3% of 973 lines (67.7% of branches)" in block


BACKFILL = {"checked_at": "2026-12-22T09:24:21+00:00", "source": {"kind": "local"}, "passed": True,
         "late_window": {"n_events_flink": 40, "late_events": 20, "n_events_after_backfill": 60},
         "prediction_failed_windows": 8, "prediction_failed_windows_filled": 8,
         "run1": {"outcome": {"written_missing": 8, "written_incomplete": 1}, "seconds": 4.6},
         "run2": {"windows_written": 0}}


def test_backfill_line_comes_from_the_backfill_report():
    block = urr.render(None, None, backfill=BACKFILL)
    assert "scored with 40 events got 20 more" in block and "with all 60 (one point, not two)" in block
    assert "filled the 8 of 8 windows" in block and "9 windows written in 4.6 s" in block
    assert "second run: 0 written (idempotent)" in block


K8S = {"checked_at": "2026-12-22T11:00:00+00:00", "source": {"kind": "local"}, "passed": True,
       "kubernetes": "v1.31.4", "seconds_to_job_running": 41.5, "windows_scored": 40, "sites_scored": ["ward-a", "ward-b"],
       "checkpoints_completed": 3, "taskmanager_pod_deleted": {"seconds_to_new_windows": 52.1},
       "jobmanager_pod_deleted": {"seconds_to_new_windows": 77.3, "restored_checkpoint_id": 9}}


def test_k8s_line_comes_from_the_smoke_report():
    block = urr.render(None, None, k8s=K8S)
    assert "in kind (v1.31.4): job RUNNING 41.5 s" in block and "3 checkpoints, 40 windows in all" in block
    assert "new windows 52.1 s after the delete" in block and "resumed from checkpoint 9" in block
    assert "new windows 77.3 s after the delete" in block
