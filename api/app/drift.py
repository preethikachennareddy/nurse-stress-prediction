"""Drift monitoring.

Every interval, the monitor reads the last N minutes of predictions from
InfluxDB and compares them with the training distribution stored in the
model metadata, using the Population Stability Index (PSI):

    PSI = sum_i (actual_i - expected_i) * ln(actual_i / expected_i)

Rule of thumb: < 0.1 stable, 0.1-0.2 moderate shift, > 0.2 investigate.
Results are exposed as Prometheus gauges and charted in Grafana.
"""
from __future__ import annotations

import logging
import threading
from typing import Any, Dict, List, Sequence

import numpy as np
from prometheus_client import Gauge

log = logging.getLogger("drift")

PSI = Gauge("stress_drift_psi", "PSI of live data vs training reference", ["signal"])
SHARE = Gauge("stress_prediction_share", "Share of recent predictions per class", ["stress_class"])
SAMPLES = Gauge("stress_drift_window_samples", "Predictions in the drift window")

EPS = 1e-4


def psi(expected: Sequence[float], actual: Sequence[float]) -> float:
    e = np.clip(np.asarray(expected, dtype=float), EPS, None)
    a = np.clip(np.asarray(actual, dtype=float), EPS, None)
    e, a = e / e.sum(), a / a.sum()
    return float(np.sum((a - e) * np.log(a / e)))


def histogram_share(values: Sequence[float], edges: Sequence[float]) -> List[float]:
    """Share of values per bin. Outer bins are open-ended, as in the reference."""
    inner = np.asarray(edges[1:-1], dtype=float)
    idx = np.searchsorted(inner, np.asarray(values, dtype=float), side="right")
    counts = np.bincount(idx, minlength=len(edges) - 1)
    return list(counts / max(len(values), 1))


def compute_drift(reference: Dict[str, Any], rows: List[Dict[str, Any]]) -> Dict[str, float]:
    """Pure function: PSI per signal for a batch of prediction rows."""
    out: Dict[str, float] = {}
    if not rows:
        return out
    n_classes = len(reference["class_share"])
    labels = [int(r["stress_level"]) for r in rows if r.get("stress_level") is not None]
    if labels:
        counts = np.bincount(labels, minlength=n_classes)[:n_classes]
        out["prediction"] = psi(reference["class_share"], counts / counts.sum())
    for name, ref in reference["features"].items():
        vals = [r[name] for r in rows if r.get(name) is not None]
        if vals:
            out[name] = psi(ref["share"], histogram_share(vals, ref["edges"]))
    return out


class DriftMonitor(threading.Thread):
    def __init__(self, influx: Any, reference: Dict[str, Any], interval_s: int, window_min: int):
        super().__init__(daemon=True, name="drift-monitor")
        self.influx = influx
        self.reference = reference
        self.interval_s = interval_s
        self.window_min = window_min
        self._stop = threading.Event()

    def run_once(self) -> Dict[str, float]:
        fields = ["stress_level", *self.reference["features"].keys()]
        rows = self.influx.recent(fields, self.window_min)
        SAMPLES.set(len(rows))
        result = compute_drift(self.reference, rows)
        for signal, value in result.items():
            PSI.labels(signal=signal).set(value)
        labels = [int(r["stress_level"]) for r in rows if r.get("stress_level") is not None]
        if labels:
            counts = np.bincount(labels, minlength=3)
            for cls, c in enumerate(counts[:3]):
                SHARE.labels(stress_class=str(cls)).set(c / len(labels))
        return result

    def run(self) -> None:
        while not self._stop.is_set():
            try:
                self.run_once()
            except Exception as exc:  # keep monitoring even if Influx hiccups
                log.warning("drift check failed: %s", exc)
            self._stop.wait(self.interval_s)

    def stop(self) -> None:
        self._stop.set()
