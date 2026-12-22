"""
The window feature contract, shared by training and serving.

Flink computes exactly these features in StressWindowAggregator.java, using the
same running sums (count, sum, sum of squares, min, max) so the window can be
built incrementally and merged. tests/fixtures/feature_parity.json is checked
by both the Python tests and the Java tests, so the two implementations cannot
drift apart silently.

Channels
    EDA, HR, TEMP : as recorded
    ACC           : accelerometer magnitude sqrt(X^2 + Y^2 + Z^2)
Statistics per channel
    mean, std (population), min, max
"""
from __future__ import annotations

import math
from typing import Dict, Iterable, Mapping

import numpy as np
import pandas as pd

CHANNELS = ("EDA", "HR", "TEMP", "ACC")
STATS = ("mean", "std", "min", "max")
FEATURE_NAMES = tuple(f"{c.lower()}_{s}" for c in CHANNELS for s in STATS)
SAMPLE_RATE_HZ = 32


def acc_magnitude(x, y, z):
    return np.sqrt(np.square(x) + np.square(y) + np.square(z))


def _stats_from_sums(n: float, s: float, ss: float, mn: float, mx: float) -> tuple:
    mean = s / n
    var = max(ss / n - mean * mean, 0.0)
    return mean, math.sqrt(var), mn, mx


def window_features(events: Iterable[Mapping[str, float]]) -> Dict[str, float]:
    """Reference implementation for one window of raw events (dicts with
    X, Y, Z, EDA, HR, TEMP). Mirrors the Java aggregator step by step."""
    acc = {c: [0, 0.0, 0.0, math.inf, -math.inf] for c in CHANNELS}
    for e in events:
        values = {
            "EDA": float(e["EDA"]),
            "HR": float(e["HR"]),
            "TEMP": float(e["TEMP"]),
            "ACC": math.sqrt(float(e["X"]) ** 2 + float(e["Y"]) ** 2 + float(e["Z"]) ** 2),
        }
        for c, v in values.items():
            a = acc[c]
            a[0] += 1
            a[1] += v
            a[2] += v * v
            a[3] = min(a[3], v)
            a[4] = max(a[4], v)
    if acc["EDA"][0] == 0:
        raise ValueError("empty window")
    out = {}
    for c in CHANNELS:
        mean, std, mn, mx = _stats_from_sums(*acc[c])
        for name, val in zip(STATS, (mean, std, mn, mx), strict=True):
            out[f"{c.lower()}_{name}"] = val
    return out


def assign_windows(ts_ms: np.ndarray, window_s: int) -> np.ndarray:
    """Tumbling event-time windows aligned to the epoch, like Flink's
    TumblingEventTimeWindows with offset 0. Returns the window start (ms)."""
    w = window_s * 1000
    return (ts_ms // w) * w


def windowed_features(df: pd.DataFrame, window_s: int, min_fill: float = 0.5) -> pd.DataFrame:
    """Vectorised version for training.

    df needs columns: id, ts_ms, X, Y, Z, EDA, HR, TEMP and optionally label.
    Returns one row per (id, window_start) with FEATURE_NAMES, n_events and the
    majority label with its purity. Windows with fewer than min_fill of the
    expected samples are dropped (device gaps)."""
    d = df.copy()
    d["ACC"] = acc_magnitude(d["X"].to_numpy(np.float64), d["Y"].to_numpy(np.float64),
                             d["Z"].to_numpy(np.float64))
    d["window_start"] = assign_windows(d["ts_ms"].to_numpy(np.int64), window_s)
    for c in ("EDA", "HR", "TEMP"):
        d[c] = d[c].astype(np.float64)
    for c in CHANNELS:
        d[f"{c}_sq"] = d[c] * d[c]

    g = d.groupby(["id", "window_start"], sort=True)
    agg = {"n_events": ("EDA", "size")}
    for c in CHANNELS:
        agg[f"{c}_sum"] = (c, "sum")
        agg[f"{c}_sumsq"] = (f"{c}_sq", "sum")
        agg[f"{c}_min"] = (c, "min")
        agg[f"{c}_max"] = (c, "max")
    out = g.agg(**agg).reset_index()

    n = out["n_events"].to_numpy(np.float64)
    for c in CHANNELS:
        mean = out[f"{c}_sum"].to_numpy() / n
        var = np.maximum(out[f"{c}_sumsq"].to_numpy() / n - mean * mean, 0.0)
        out[f"{c.lower()}_mean"] = mean
        out[f"{c.lower()}_std"] = np.sqrt(var)
        out[f"{c.lower()}_min"] = out[f"{c}_min"]
        out[f"{c.lower()}_max"] = out[f"{c}_max"]

    if "label" in d.columns:
        counts = d.groupby(["id", "window_start", "label"]).size().rename("k").reset_index()
        counts = counts.sort_values(["id", "window_start", "k"], ascending=[True, True, False])
        top = counts.drop_duplicates(["id", "window_start"])
        out = out.merge(top[["id", "window_start", "label", "k"]], on=["id", "window_start"])
        out["label_purity"] = out["k"] / out["n_events"]
        out = out.drop(columns="k")

    expected = window_s * SAMPLE_RATE_HZ
    out = out[out["n_events"] >= min_fill * expected]
    keep = ["id", "window_start", "n_events", *FEATURE_NAMES]
    if "label" in out.columns:
        keep += ["label", "label_purity"]
    return out[keep].reset_index(drop=True)
