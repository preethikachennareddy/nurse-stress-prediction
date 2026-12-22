"""
Probability calibration for the served model.

Alerts threshold P(high stress), so that number has to mean what it says: of
the windows scored 0.7, about 70% should really be high stress.

Two methods, both fit on out-of-fold (held-out nurse) predictions:

* temperature: one scalar T, p' = softmax(log(p) / T). Monotone, keeps the
  ranking, cannot overfit much (one parameter).
* isotonic: one isotonic regression per class (p_c -> P(y = c)), then the row
  is renormalised. More flexible; needs more data.

Honest before/after numbers (`evaluate`): for each held-out nurse, the
calibrator is fit on the out-of-fold predictions of the OTHER nurses only and
applied to that nurse. The method with the lower nested Brier score of
P(high stress) is the one exported, because that is the number alerts
threshold (rule fixed here, before seeing real results); it is fit on all
out-of-fold predictions. If neither method beats the raw probabilities, the
raw probabilities are served.

Serving: `to_metadata` / `apply_metadata` round-trip the fitted calibrator
through metadata.json; api/app/model.py applies it with the same arithmetic.
"""
from __future__ import annotations

from typing import Dict, Optional

import numpy as np

N_CLASSES = 3
HIGH = 2
EPS = 1e-12


# ---------------------------------------------------------------- metrics
def brier(y: np.ndarray, p: np.ndarray) -> float:
    """Multiclass Brier score: mean over windows of sum_c (p_c - 1[y = c])^2. Lower is better."""
    onehot = np.eye(N_CLASSES)[y]
    return float(np.mean(np.sum((p - onehot) ** 2, axis=1)))


def brier_binary(hit: np.ndarray, q: np.ndarray) -> float:
    return float(np.mean((q - hit) ** 2))


def ece(hit: np.ndarray, q: np.ndarray, bins: int = 15) -> float:
    """Expected calibration error of probabilities q for binary outcomes hit (equal-width bins)."""
    idx = np.minimum((q * bins).astype(int), bins - 1)
    total = 0.0
    for b in range(bins):
        m = idx == b
        if m.any():
            total += m.sum() * abs(q[m].mean() - hit[m].mean())
    return float(total / len(q))


def reliability(hit: np.ndarray, q: np.ndarray, bins: int = 10) -> Dict:
    idx = np.minimum((q * bins).astype(int), bins - 1)
    out = {"bin_mean_predicted": [], "bin_observed": [], "bin_count": []}
    for b in range(bins):
        m = idx == b
        out["bin_count"].append(int(m.sum()))
        out["bin_mean_predicted"].append(float(q[m].mean()) if m.any() else None)
        out["bin_observed"].append(float(hit[m].mean()) if m.any() else None)
    return out


def scores(y: np.ndarray, p: np.ndarray) -> Dict:
    top = p.argmax(1)
    high = (y == HIGH).astype(float)
    return {
        "brier": round(brier(y, p), 4),
        "ece_top_label": round(ece((top == y).astype(float), p.max(1)), 4),
        "brier_high": round(brier_binary(high, p[:, HIGH]), 4),
        "ece_high": round(ece(high, p[:, HIGH]), 4),
        "log_loss": round(float(-np.mean(np.log(np.clip(p[np.arange(len(y)), y], EPS, 1)))), 4),
    }


# ---------------------------------------------------------------- calibrators
def _softmax_log(p: np.ndarray, t: float) -> np.ndarray:
    z = np.log(np.clip(p, EPS, 1)) / t
    z -= z.max(axis=1, keepdims=True)
    e = np.exp(z)
    return e / e.sum(axis=1, keepdims=True)


def fit_temperature(y: np.ndarray, p: np.ndarray) -> Dict:
    from scipy.optimize import minimize_scalar

    def nll(t):
        q = _softmax_log(p, t)
        return -np.mean(np.log(np.clip(q[np.arange(len(y)), y], EPS, 1)))

    res = minimize_scalar(nll, bounds=(0.05, 20.0), method="bounded")
    return {"method": "temperature", "temperature": float(res.x)}


def fit_isotonic(y: np.ndarray, p: np.ndarray) -> Dict:
    from sklearn.isotonic import IsotonicRegression

    per_class = []
    for c in range(N_CLASSES):
        iso = IsotonicRegression(y_min=0.0, y_max=1.0, out_of_bounds="clip").fit(p[:, c], (y == c).astype(float))
        per_class.append({"x": [float(v) for v in iso.X_thresholds_], "y": [float(v) for v in iso.y_thresholds_]})
    return {"method": "isotonic", "classes": per_class}


FITTERS = {"temperature": fit_temperature, "isotonic": fit_isotonic}


def apply_metadata(cal: Optional[Dict], p: np.ndarray) -> np.ndarray:
    """Applies a calibrator stored in metadata.json. None or method 'none' = identity."""
    p = np.asarray(p, dtype=np.float64)
    if not cal or cal.get("method", "none") == "none":
        return p
    if cal["method"] == "temperature":
        return _softmax_log(p, cal["temperature"])
    if cal["method"] == "isotonic":
        q = np.column_stack([np.interp(p[:, c], cal["classes"][c]["x"], cal["classes"][c]["y"])
                             for c in range(N_CLASSES)])
        s = q.sum(axis=1, keepdims=True)
        return np.where(s > 0, q / np.where(s > 0, s, 1), 1.0 / N_CLASSES)
    raise ValueError(f"unknown calibration method {cal['method']}")


# ---------------------------------------------------------------- evaluation
def nested_calibrated(y: np.ndarray, p: np.ndarray, groups: np.ndarray, method: str) -> np.ndarray:
    """Each nurse's probabilities calibrated by a calibrator fit on the other nurses only."""
    out = np.empty_like(p)
    for g in np.unique(groups):
        m = groups == g
        cal = FITTERS[method](y[~m], p[~m])
        out[m] = apply_metadata(cal, p[m])
    return out


def evaluate(y: np.ndarray, p: np.ndarray, groups: np.ndarray) -> Dict:
    """Before/after scores (nested by nurse), the chosen method and the calibrator to export."""
    high = (y == HIGH).astype(float)
    result = {"uncalibrated": {**scores(y, p), "reliability_high": reliability(high, p[:, HIGH])}, "methods": {}}
    nested = {}
    for name in FITTERS:
        nested[name] = nested_calibrated(y, p, groups, name)
        result["methods"][name] = {**scores(y, nested[name]),
                                   "reliability_high": reliability(high, nested[name][:, HIGH])}
    best = min(FITTERS, key=lambda k: result["methods"][k]["brier_high"])
    if result["methods"][best]["brier_high"] >= result["uncalibrated"]["brier_high"]:
        best = "none"  # calibration did not help on held-out nurses: serve raw probabilities
    result["chosen"] = best
    result["rule"] = ("lowest nested (leave-one-nurse-out) Brier score of P(high stress); "
                      "'none' if no method beats the uncalibrated probabilities")
    result["exported"] = {"method": "none"} if best == "none" else FITTERS[best](y, p)
    result["_nested_probabilities"] = p if best == "none" else nested[best]  # not serialised
    return result
