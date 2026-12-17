"""scripts/latency.py: steady-state end-to-end latency from InfluxDB rows."""
import importlib.util
import math
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_spec = importlib.util.spec_from_file_location("latency", os.path.join(ROOT, "scripts", "latency.py"))
latency = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(latency)


def test_percentile_nearest_rank():
    v = list(range(1, 101))
    assert latency.percentile(v, 95) == 95
    assert latency.percentile(v, 50) == 50
    assert latency.percentile([7], 95) == 7
    assert latency.percentile([3, 1, 2], 100) == 3
    assert math.isnan(latency.percentile([], 95))


def test_warmup_windows_are_dropped_per_nurse_in_window_order():
    rows = [
        # out of order on purpose; the two earliest windows per nurse are startup backlog
        {"id": "A", "time": 60_000, "e2e_latency_ms": 3000},
        {"id": "A", "time": 0, "e2e_latency_ms": 14000},
        {"id": "A", "time": 30_000, "e2e_latency_ms": 9000},
        {"id": "A", "time": 90_000, "e2e_latency_ms": 3200},
        {"id": "B", "time": 0, "e2e_latency_ms": 13000},
        {"id": "B", "time": 30_000, "e2e_latency_ms": 8000},
        {"id": "B", "time": 60_000, "e2e_latency_ms": None},  # field missing: skipped
        {"id": "B", "time": 90_000, "e2e_latency_ms": 2900},
    ]
    steady = latency.steady_state(rows, warmup_windows=2)
    assert steady == {"A": [3000.0, 3200.0], "B": [2900.0]}
    s = latency.summarize(steady)
    assert s["windows"] == 3 and s["windows_per_nurse"] == {"A": 2, "B": 1}
    assert s["p95_ms"] == 3200 and s["p50_ms"] == 3000 and s["max_ms"] == 3200


def test_empty_input_gives_nan_not_an_exception():
    s = latency.summarize(latency.steady_state([], 2))
    assert s["windows"] == 0 and math.isnan(s["p95_ms"])
