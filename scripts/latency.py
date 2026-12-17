"""End-to-end latency summary from the per-window `e2e_latency_ms` field in InfluxDB.

`e2e_latency_ms` = time the prediction reached the InfluxDB sink minus the Kafka
timestamp of the newest event in the window. The Flink histogram
(`stressE2eLatencyMs`) measures the same thing at flush time, so it also
includes the sink's batching (at most `influxFlushIntervalMs`, 1 s).

Warm-up: the first windows of each nurse hold events that sat in Kafka while
the Flink job was still starting, so their latency is startup backlog, not
pipeline latency. They are dropped before computing percentiles.

Pure functions (stdlib only), unit-tested in tests/test_latency.py.
"""
from __future__ import annotations

import math
from typing import Dict, Iterable, List, Mapping, Sequence


def percentile(values: Sequence[float], q: float) -> float:
    """Nearest-rank percentile (q in 0..100). NaN for an empty input."""
    if not values:
        return math.nan
    s = sorted(values)
    rank = max(1, math.ceil(q / 100 * len(s)))
    return float(s[rank - 1])


def steady_state(rows: Iterable[Mapping], warmup_windows: int) -> Dict[str, List[float]]:
    """Per nurse, latencies of windows after the first `warmup_windows` (ordered by window start).

    rows: dicts with "id", "time" (window start, ms) and "e2e_latency_ms" (None is skipped).
    """
    by_nurse: Dict[str, list] = {}
    for r in rows:
        if r.get("e2e_latency_ms") is None:
            continue
        by_nurse.setdefault(r["id"], []).append((int(r["time"]), float(r["e2e_latency_ms"])))
    return {n: [v for _, v in sorted(ws)[warmup_windows:]] for n, ws in by_nurse.items()}


def summarize(per_nurse: Mapping[str, Sequence[float]]) -> dict:
    allv = [v for vs in per_nurse.values() for v in vs]
    return {
        "windows": len(allv),
        "windows_per_nurse": {n: len(vs) for n, vs in sorted(per_nurse.items())},
        "p50_ms": percentile(allv, 50),
        "p95_ms": percentile(allv, 95),
        "max_ms": max(allv) if allv else math.nan,
    }
