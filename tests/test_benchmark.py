import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import benchmark  # noqa: E402


def _config(mult, par, kafka, producer_cpu, p95):
    return {"load_multiplier": mult, "parallelism": par, "virtual_nurses": 2 * mult, "window_seconds": 30,
            "measure_seconds": 120, "offered_events_per_s": 64 * mult, "kafka_events_per_s": kafka,
            "flink_events_per_s": kafka, "windows_per_s": 2 * mult / 30, "api_requests_per_s": 2 * mult / 30,
            "api_model_ms_mean": 1.5, "e2e_latency_p50_ms": p95 - 100, "e2e_latency_p95_ms": p95,
            "latency_windows": 8, "lag_records_max": None if mult == 1 else 1234.0, "lag_records_first_last": None,
            "busy_ms_per_s": {"window features predict": 71.2, "source validate": 55.7},
            "backpressured_ms_per_s": {}, "cpu_percent": {"csv-producer": producer_cpu, "kafka": 40.0},
            "job_id": "x"}


def _run(configs, source=None):
    return {"started_at": "2026-12-22T05:00:00+00:00", "warmup_seconds": 60, "measure_seconds": 120, "note": "n",
            "machine": {"cpus": 4, "cpu_model": "test cpu", "mem_gb": 15.7, "source": source or {}},
            "configs": configs}


def test_report_tables_come_from_the_json(tmp_path):
    data = {"runs": {
        "before": _run([_config(1, 2, 64, 8, 5200), _config(100, 2, 6271, 93, 5600)]),
        "after": _run([_config(1, 2, 64, 1, 5290), _config(100, 2, 6400, 17, 5548), _config(400, 2, 25600, 61, 6429)],
                      {"run_id": 42, "run_url": "https://example.invalid/runs/42"}),
    }}
    doc = tmp_path / "docs" / "benchmarks.md"
    doc.parent.mkdir()
    benchmark.write_report(data, str(doc))
    text = doc.read_text()
    assert (tmp_path / "docs" / "figures" / "benchmark.svg").exists()
    assert "## Run: before" in text and "## Run: after" in text and "[CI run 42](https://example.invalid/runs/42)" in text
    assert "| 400× · p2 | 800 | 25,600 | 25,600 | 25,600 | 26.67 | 6.3 / 6.4 s | 1,234 |" in text
    assert "window features predict (71) | csv-producer 61, kafka 40 |" in text
    # Before/after only for configs both runs measured, in run order.
    assert "| 100× · p2 | 6,271 of 6,400 · 93 · 5.6 | 6,400 of 6,400 · 17 · 5.5 |" in text
    assert "| 400× · p2 | 25,600 of" not in text.split("## Before / after")[1].split("## Run")[0]
    assert "| 1× · p2 | 2 | 64 | 64 | 64 | 0.07 | 5.2 / 5.3 s | - |" in text


def test_single_run_has_no_comparison(tmp_path):
    doc = tmp_path / "benchmarks.md"
    benchmark.write_report({"runs": {"only": _run([_config(1, 2, 64, 8, 5200)])}}, str(doc))
    assert "Before / after" not in doc.read_text()


def test_increase_queries_every_counter(monkeypatch):
    seen = []
    monkeypatch.setattr(benchmark, "prom", lambda q: seen.append(q) or 120.0)
    out = benchmark.increases(120)
    assert set(out) == set(benchmark.COUNTERS) and all(v == 120.0 for v in out.values())
    assert all(q.startswith("sum(increase(") and q.endswith("[120s]))") for q in seen)


def test_by_task_keeps_the_max_subtask_and_skips_nan(monkeypatch):
    res = {"data": {"result": [
        {"metric": {"task_name": "Source:_kafka"}, "value": [0, "10"]},
        {"metric": {"task_name": "Source:_kafka"}, "value": [0, "30"]},
        {"metric": {"task_name": "window"}, "value": [0, "NaN"]},
    ]}}
    monkeypatch.setattr(benchmark, "get_json", lambda url: res)
    assert benchmark.by_task("busyTimeMsPerSecond") == {"Source: kafka": 30.0}
