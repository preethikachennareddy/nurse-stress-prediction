"""Why the model scored a window the way it did: the top SHAP contributions (LightGBM
pred_contrib, exact TreeSHAP) as sentences a charge nurse can read.

Contributions are on the model's raw score for the explained class (its log-odds before
softmax and calibration), where they add up exactly: base value + contributions = raw
score. Calibration is applied after and changes the probability scale.

This explains the model, not the nurse: "heart rate pushed the score up" is a statement
about what the model reacts to, not a clinical finding.
"""
from __future__ import annotations

import bisect
from typing import Any, Dict, List, Mapping, Optional

import numpy as np

from .model import STRESS_LABELS, StressModel

SIGNALS = {
    "hr": ("heart rate", "bpm", 0),
    "eda": ("skin conductance (EDA)", "µS", 2),
    "temp": ("skin temperature", "°C", 1),
    "acc": ("movement (accelerometer magnitude)", "", 1),
}
STATS = {
    "mean": "average {}",
    "std": "variability of {}",
    "min": "lowest {}",
    "max": "highest {}",
}
CLASS_TEXT = {0: "no stress", 1: "moderate stress", 2: "high stress"}


def describe_feature(name: str) -> str:
    signal, _, stat = name.rpartition("_")
    label = SIGNALS.get(signal, (signal, "", 2))[0]
    return STATS.get(stat, "{} (" + stat + ")").format(label)


def format_value(name: str, value: float) -> str:
    signal = name.rpartition("_")[0]
    _, unit, digits = SIGNALS.get(signal, ("", "", 2))
    return f"{value:.{digits}f}{(' ' + unit) if unit else ''}"


def percentile_band(reference: Optional[Dict[str, Any]], name: str, value: float) -> Optional[str]:
    """Where the value falls among training windows, from the decile edges stored for drift
    monitoring (metadata.json "reference"). None for features without a stored reference."""
    edges = (((reference or {}).get("features") or {}).get(name) or {}).get("edges")
    if not edges or len(edges) < 3:
        return None
    inner = edges[1:-1]  # decile boundaries
    i = bisect.bisect_right(inner, value)
    n = len(inner) + 1
    if i == 0:
        return f"lower than {100 - 100 // n}% of training windows"
    if i == n - 1:
        return f"higher than {100 - 100 // n}% of training windows"
    lo, hi = i * 100 // n, (i + 1) * 100 // n
    return f"between the {lo}th and {hi}th percentile of training windows"


def explain(model: StressModel, features: Mapping[str, float], top: int = 3,
            target_class: Optional[int] = None) -> Dict[str, Any]:
    x = model.vectorize(features)
    probs = model.predict_proba(features)
    predicted = max(probs, key=lambda k: probs[k])
    cls = predicted if target_class is None else int(target_class)
    n_feat = len(model.feature_names)
    contrib = np.asarray(model.booster.predict(x, pred_contrib=True)).reshape(-1, n_feat + 1)
    row = contrib[cls]
    order = sorted(range(n_feat), key=lambda i: -abs(row[i]))[:top]
    reasons: List[Dict[str, Any]] = []
    for i in order:
        name = model.feature_names[i]
        value = float(x[0, i])
        c = float(row[i])
        band = percentile_band(model.metadata.get("reference"), name, value)
        what = describe_feature(name)
        lead = f"{what[0].upper()}{what[1:]} was {format_value(name, value)}{f' ({band})' if band else ''}"
        if abs(c) < 1e-9:
            direction, effect = "none", "the model did not use it for this score"
        else:
            direction = "up" if c > 0 else "down"
            effect = f"this pushed the score {'toward' if c > 0 else 'away from'} {CLASS_TEXT[cls]}"
        reasons.append({"feature": name, "value": value, "contribution": round(c, 4),
                        "direction": direction, "percentile_band": band, "text": f"{lead}; {effect}."})
    return {
        "explained_class": STRESS_LABELS[cls],
        "predicted_class": STRESS_LABELS[predicted],
        "probability": round(probs[cls], 4),
        "base_value": round(float(row[-1]), 4),
        "raw_score": round(float(row.sum()), 4),
        "reasons": reasons,
        "model_version": model.version,
        "method": "LightGBM pred_contrib (exact TreeSHAP) on the raw score of the explained class, before "
                  "softmax and calibration; base_value + all contributions = raw_score",
        "note": "Explains what the model reacted to in this window, not a clinical finding.",
    }
