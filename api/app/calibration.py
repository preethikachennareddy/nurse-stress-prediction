"""Applies the calibrator exported in metadata.json["calibration"].

Same arithmetic as ml_model/stress_ml/calibration.py:apply_metadata (the API
image does not ship the training package); tests/test_calibration.py checks
the two agree.
"""
from __future__ import annotations

from typing import Optional

import numpy as np

EPS = 1e-12


def apply(cal: Optional[dict], p: np.ndarray) -> np.ndarray:
    p = np.asarray(p, dtype=np.float64)
    method = (cal or {}).get("method", "none")
    if method == "none":
        return p
    if method == "temperature":
        z = np.log(np.clip(p, EPS, 1)) / float(cal["temperature"])
        z -= z.max(axis=1, keepdims=True)
        e = np.exp(z)
        return e / e.sum(axis=1, keepdims=True)
    if method == "isotonic":
        q = np.column_stack([np.interp(p[:, c], cal["classes"][c]["x"], cal["classes"][c]["y"])
                             for c in range(p.shape[1])])
        s = q.sum(axis=1, keepdims=True)
        return np.where(s > 0, q / np.where(s > 0, s, 1), 1.0 / p.shape[1])
    raise ValueError(f"unknown calibration method {method!r}")
