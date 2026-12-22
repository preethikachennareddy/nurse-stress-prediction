"""Applies the calibrator exported in metadata.json["calibration"].

Same arithmetic as ml_model/stress_ml/calibration.py:apply_metadata (the API
image does not ship the training package); tests/test_calibration.py checks
the two agree.
"""
from __future__ import annotations

from typing import Any, Dict, Optional

import numpy as np
import numpy.typing as npt

EPS = 1e-12


def apply(cal: Optional[Dict[str, Any]], probs: npt.ArrayLike) -> npt.NDArray[np.float64]:
    p = np.asarray(probs, dtype=np.float64)
    cal = cal or {}
    method = cal.get("method", "none")
    if method == "none":
        return p
    if method == "temperature":
        z = np.log(np.clip(p, EPS, 1)) / float(cal["temperature"])
        z -= z.max(axis=1, keepdims=True)
        e = np.exp(z)
        out: npt.NDArray[np.float64] = e / e.sum(axis=1, keepdims=True)
        return out
    if method == "isotonic":
        q = np.column_stack([np.interp(p[:, c], cal["classes"][c]["x"], cal["classes"][c]["y"])
                             for c in range(p.shape[1])])
        s = q.sum(axis=1, keepdims=True)
        res: npt.NDArray[np.float64] = np.where(s > 0, q / np.where(s > 0, s, 1), 1.0 / p.shape[1])
        return res
    raise ValueError(f"unknown calibration method {method!r}")
