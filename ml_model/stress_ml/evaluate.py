"""Subject-wise evaluation helpers.

Why nurse-level splits: the sensors sample 32 times a second and the stress
label stays constant for long stretches, so neighbouring rows (or windows) are
near-copies with the same label. A random split puts near-copies of every test
sample into training and measures memorisation. Holding out whole nurses
measures what matters in deployment: how well the model works on a nurse it
has never seen.
"""
from __future__ import annotations

from typing import Callable, Dict, Optional

import numpy as np
import pandas as pd
from sklearn.metrics import accuracy_score, balanced_accuracy_score, confusion_matrix, f1_score
from sklearn.model_selection import GroupKFold, LeaveOneGroupOut

N_CLASSES = 3


def splitter(n_folds: Optional[int]):
    return LeaveOneGroupOut() if not n_folds else GroupKFold(n_splits=n_folds)


def proba_3(model, x) -> np.ndarray:
    """predict_proba with one column per class 0..2, even if a class was
    missing from the training fold."""
    p = model.predict_proba(x)
    classes = getattr(model, "classes_", np.arange(p.shape[1]))
    out = np.zeros((len(p), N_CLASSES))
    for j, c in enumerate(classes):
        out[:, int(c)] = p[:, j]
    return out


def cross_val_predict(make_model: Callable, x, y: np.ndarray, groups: np.ndarray,
                      n_folds: Optional[int] = None,
                      on_fold: Optional[Callable] = None) -> np.ndarray:
    """Out-of-fold class probabilities. `x` may be a DataFrame or an ndarray."""
    proba = np.zeros((len(y), N_CLASSES))
    take = (lambda idx: x.iloc[idx]) if isinstance(x, pd.DataFrame) else (lambda idx: x[idx])
    for fold, (tr, te) in enumerate(splitter(n_folds).split(np.zeros(len(y)), y, groups)):
        model = make_model()
        model.fit(take(tr), y[tr])
        proba[te] = proba_3(model, take(te))
        if on_fold:
            on_fold(fold, model, tr, te)
    return proba


def summarize(y: np.ndarray, proba: np.ndarray, groups: np.ndarray) -> Dict:
    pred = proba.argmax(axis=1)
    per_nurse = {}
    for g in np.unique(groups):
        m = groups == g
        present = np.unique(y[m])
        per_nurse[str(g)] = {
            "n": int(m.sum()),
            "classes_present": [int(c) for c in present],
            "accuracy": float(accuracy_score(y[m], pred[m])),
            "macro_f1": float(f1_score(y[m], pred[m], labels=present, average="macro", zero_division=0)),
        }
    nurse_f1 = np.array([v["macro_f1"] for v in per_nurse.values()])
    return {
        "macro_f1": float(f1_score(y, pred, average="macro", zero_division=0)),
        "accuracy": float(accuracy_score(y, pred)),
        "balanced_accuracy": float(balanced_accuracy_score(y, pred)),
        "per_nurse_macro_f1_mean": float(nurse_f1.mean()),
        "per_nurse_macro_f1_std": float(nurse_f1.std()),
        "confusion_matrix": confusion_matrix(y, pred, labels=list(range(N_CLASSES))).tolist(),
        "per_nurse": per_nurse,
    }


def majority_baseline(y: np.ndarray, groups: np.ndarray, n_folds: Optional[int] = None) -> Dict:
    """Predict the most common training class for every test sample."""
    proba = np.zeros((len(y), N_CLASSES))
    for tr, te in splitter(n_folds).split(np.zeros(len(y)), y, groups):
        proba[te, np.bincount(y[tr], minlength=N_CLASSES).argmax()] = 1.0
    return summarize(y, proba, groups)


def permutation_importance(model, x: pd.DataFrame, y: np.ndarray, columns_by_name: Dict[str, list],
                           rng: np.random.Generator, repeats: int = 3) -> Dict[str, float]:
    """Drop in macro-F1 when a feature (or a group of features, permuted
    together) is shuffled in held-out data."""
    base = f1_score(y, proba_3(model, x).argmax(1), average="macro", zero_division=0)
    out = {}
    for name, cols in columns_by_name.items():
        drops = []
        for _ in range(repeats):
            xp = x.copy()
            perm = rng.permutation(len(xp))
            for c in cols:
                xp[c] = xp[c].to_numpy()[perm]
            drops.append(base - f1_score(y, proba_3(model, xp).argmax(1), average="macro", zero_division=0))
        out[name] = float(np.mean(drops))
    return out
