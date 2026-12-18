"""
Personalised baselines: window features relative to the nurse's own normal.

Hypothesis: stress shows up as a change from a nurse's own baseline, so
features expressed relative to that baseline should transfer better to nurses
the model has never seen than absolute values (resting HR and skin
conductance differ a lot between people).

Contract (this is what a streaming implementation has to reproduce):

* Per nurse, windows are processed in window-start order. Each window feature
  f has a running mean and variance (Welford's algorithm) over that nurse's
  EARLIER windows only. The current window is scored first and added to the
  baseline afterwards, so no window ever sees itself or anything later.
* Only full-enough windows (n_events >= MIN_FILL of the expected samples, the
  same rule training uses) update the baseline; sparse windows are scored but
  do not move it.
* Warm-up: until the baseline holds ceil(warmup_minutes * 60 / window_s)
  windows, every z-score is 0 and `baseline_ready` is 0. After that
  z = (x - mean) / max(std, STD_FLOOR), clipped to [-Z_CLIP, Z_CLIP], and
  `baseline_ready` is 1.
* The baseline uses features only, never labels, and keeps growing across
  shifts (cumulative, no forgetting).

Evaluation (`run_experiment`): LightGBM with leave-one-nurse-out CV on three
feature sets: absolute (the 16 served features), relative (16 z-scores +
baseline_ready) and both. For the held-out nurse the z-scores come from its
own earlier windows, exactly as they would in deployment.

The decision rule is fixed here, before seeing real results: adopt the
relative features only if, at the pre-registered warm-up, the better of
"relative" / "absolute+relative" beats "absolute" by at least MIN_GAIN pooled
held-out macro-F1 AND improves per-nurse macro-F1 for more than half of the
nurses. Other warm-ups are reported as a sensitivity check only, not used
to pick a winner (picking the best of several on the same folds would
overstate the gain).
"""
from __future__ import annotations

import argparse
import json
import math
import os
from typing import Callable, Dict, Iterable, List, Optional, Sequence

import numpy as np
import pandas as pd

from . import evaluate as ev
from .features import FEATURE_NAMES, SAMPLE_RATE_HZ

Z_CLIP = 5.0
STD_FLOOR = 1e-6
MIN_FILL = 0.5
PREREGISTERED_WARMUP_MIN = 30
MIN_GAIN = 0.01
Z_NAMES = tuple(f"{f}_z" for f in FEATURE_NAMES)
READY = "baseline_ready"
RELATIVE_FEATURES = (*Z_NAMES, READY)
FEATURE_SETS = {
    "absolute": tuple(FEATURE_NAMES),
    "relative": RELATIVE_FEATURES,
    "absolute+relative": (*FEATURE_NAMES, *RELATIVE_FEATURES),
}


def warmup_windows(warmup_minutes: float, window_s: int) -> int:
    return int(math.ceil(warmup_minutes * 60 / window_s))


class RunningBaseline:
    """Welford running mean/variance for a vector of features (population variance,
    like the window std). One instance per nurse."""

    def __init__(self, n_features: int):
        self.n = 0
        self.mean = np.zeros(n_features)
        self.m2 = np.zeros(n_features)

    def update(self, x: np.ndarray) -> None:
        self.n += 1
        delta = x - self.mean
        self.mean = self.mean + delta / self.n
        self.m2 = self.m2 + delta * (x - self.mean)

    def std(self) -> np.ndarray:
        return np.sqrt(self.m2 / self.n) if self.n else np.zeros_like(self.mean)

    def zscores(self, x: np.ndarray, min_windows: int) -> tuple:
        """(z, ready) for a window, using only what was added before it."""
        if self.n < max(min_windows, 1):
            return np.zeros_like(x), 0
        z = (x - self.mean) / np.maximum(self.std(), STD_FLOOR)
        return np.clip(z, -Z_CLIP, Z_CLIP), 1


def add_relative_features(windows: pd.DataFrame, window_s: int, warmup_minutes: float,
                          min_fill: float = MIN_FILL) -> pd.DataFrame:
    """Adds Z_NAMES and READY to a window table (columns id, window_start, n_events and
    FEATURE_NAMES), computed per nurse in window-start order from earlier windows only."""
    min_windows = warmup_windows(warmup_minutes, window_s)
    min_events = min_fill * window_s * SAMPLE_RATE_HZ
    out = windows.sort_values(["id", "window_start"], kind="mergesort").reset_index(drop=True)
    x_all = out[list(FEATURE_NAMES)].to_numpy(np.float64)
    z_all = np.zeros_like(x_all)
    ready = np.zeros(len(out), dtype=np.int8)
    full = out["n_events"].to_numpy() >= min_events
    for _, idx in out.groupby("id", sort=False).indices.items():
        b = RunningBaseline(len(FEATURE_NAMES))
        for i in idx:  # already in window-start order
            z_all[i], ready[i] = b.zscores(x_all[i], min_windows)
            if full[i]:
                b.update(x_all[i])
    for j, name in enumerate(Z_NAMES):
        out[name] = z_all[:, j]
    out[READY] = ready
    return out


def _paired(base: Dict, other: Dict) -> Dict:
    deltas = {n: other["per_nurse"][n]["macro_f1"] - base["per_nurse"][n]["macro_f1"]
              for n in base["per_nurse"]}
    d = np.array(list(deltas.values()))
    return {"per_nurse_delta": {n: round(v, 4) for n, v in sorted(deltas.items())},
            "mean_delta": float(d.mean()), "nurses_improved": int((d > 0).sum()), "nurses": int(len(d))}


def _short(m: Dict) -> Dict:
    keys = ("macro_f1", "accuracy", "balanced_accuracy", "per_nurse_macro_f1_mean", "per_nurse_macro_f1_std")
    return {k: round(m[k], 4) for k in keys}


def decide(per_warmup: Dict, warmup: int = PREREGISTERED_WARMUP_MIN) -> Dict:
    """Applies the pre-registered rule to the results at `warmup` minutes."""
    r = per_warmup[str(warmup)]
    base = r["absolute"]["macro_f1"]
    best = max(("relative", "absolute+relative"), key=lambda k: r[k]["macro_f1"])
    gain = r[best]["macro_f1"] - base
    paired = r["paired_vs_absolute"][best]
    majority = paired["nurses_improved"] * 2 > paired["nurses"]
    adopt = gain >= MIN_GAIN and majority
    why = (f"{best} vs absolute at {warmup} min warm-up: pooled macro-F1 {gain:+.3f} "
           f"(needs >= {MIN_GAIN:+.2f}), better for {paired['nurses_improved']}/{paired['nurses']} nurses "
           f"(needs > half)")
    return {"adopt": bool(adopt), "best_feature_set": best, "macro_f1_gain": round(gain, 4),
            "nurses_improved": paired["nurses_improved"], "nurses": paired["nurses"],
            "rule": f"gain >= {MIN_GAIN} and more than half of nurses improve, at the pre-registered "
                    f"{PREREGISTERED_WARMUP_MIN} min warm-up", "reason": why}


def run_experiment(windows: pd.DataFrame, window_s: int, make_model: Callable,
                   warmups: Sequence[int] = (10, PREREGISTERED_WARMUP_MIN, 60),
                   folds: Optional[int] = None, min_purity: float = 0.9,
                   log: Callable[[str], None] = print) -> Dict:
    """windows: output of windowed_features (all windows, with label and label_purity).

    Baselines are built on every full-enough window, labelled or not; models are
    trained and scored on the label-pure windows only, as in the rest of training."""
    warmups = sorted(set(int(w) for w in warmups) | {PREREGISTERED_WARMUP_MIN})
    per_warmup: Dict[str, Dict] = {}
    absolute = None
    for wu in warmups:
        t = add_relative_features(windows, window_s, wu)
        t = t[t["label_purity"] >= min_purity].reset_index(drop=True)
        y, g = t["label"].to_numpy(), t["id"].to_numpy()
        res: Dict = {"warmup_windows": warmup_windows(wu, window_s),
                     "share_scored_with_baseline": round(float(t[READY].mean()), 4)}
        full = {}
        for name, cols in FEATURE_SETS.items():
            if name == "absolute" and absolute is not None:
                full[name] = absolute  # does not depend on the warm-up
            else:
                proba = ev.cross_val_predict(make_model, t[list(cols)], y, g, folds)
                full[name] = ev.summarize(y, proba, g)
            res[name] = _short(full[name])
            log(f"  warm-up {wu:>3} min | {name:<17} macro-F1 {res[name]['macro_f1']:.3f}  per-nurse "
                f"{res[name]['per_nurse_macro_f1_mean']:.3f} ± {res[name]['per_nurse_macro_f1_std']:.3f}")
        absolute = full["absolute"]
        res["paired_vs_absolute"] = {k: _paired(full["absolute"], full[k])
                                     for k in ("relative", "absolute+relative")}
        per_warmup[str(wu)] = res
    first = next(iter(per_warmup.values()))
    return {
        "hypothesis": "features relative to a nurse's own running baseline generalise better to unseen nurses",
        "window_seconds": int(window_s),
        "windows": int(len(windows[windows["label_purity"] >= min_purity])),
        "nurses": int(first["paired_vs_absolute"]["relative"]["nurses"]),
        "contract": {"z_clip": Z_CLIP, "std_floor": STD_FLOOR, "min_fill": MIN_FILL,
                     "baseline": "cumulative Welford mean/std per nurse over earlier full windows",
                     "warmup": "z = 0 and baseline_ready = 0 until the baseline holds the warm-up windows"},
        "preregistered_warmup_minutes": PREREGISTERED_WARMUP_MIN,
        "by_warmup_minutes": per_warmup,
        "decision": decide(per_warmup),
    }


def report_lines(b: Dict, synthetic: bool = False) -> List[str]:
    """Markdown section for model_report.md."""
    d = b["decision"]
    lines = ["## 5. Personalised baselines (experiment)", ""]
    if synthetic:
        lines += ["> **Synthetic data.** The outcome below says nothing about real nurses.", ""]
    lines += [
        "Hypothesis: " + b["hypothesis"] + ". Each window feature is turned into a z-score against the "
        "nurse's running mean and std from **earlier windows only** (Welford's algorithm; z = 0 during "
        f"the warm-up; clipped to ±{b['contract']['z_clip']:g}). Every score is on held-out nurses "
        f"({b['nurses']} nurses, {b['windows']:,} windows of {b['window_seconds']} s).",
        "",
        "| Warm-up | Feature set | Macro-F1 | Balanced acc. | Per-nurse macro-F1 | Nurses better than absolute |",
        "|---|---|---|---|---|---|",
    ]
    for wu, r in b["by_warmup_minutes"].items():
        for name in FEATURE_SETS:
            m = r[name]
            p = r["paired_vs_absolute"].get(name)
            better = f"{p['nurses_improved']}/{p['nurses']}" if p else "-"
            tag = " (pre-registered)" if int(wu) == b["preregistered_warmup_minutes"] else ""
            lines.append(f"| {wu} min{tag} | {name} | {m['macro_f1']:.3f} | {m['balanced_accuracy']:.3f} | "
                         f"{m['per_nurse_macro_f1_mean']:.3f} ± {m['per_nurse_macro_f1_std']:.3f} | {better} |")
    lines += ["", f"**Decision: {'adopt' if d['adopt'] else 'do not adopt'}.** {d['reason']}. "
              f"Rule, fixed before the real run: {d['rule']}.", ""]
    if not d["adopt"]:
        lines += ["The served model keeps the 16 absolute features and Flink keeps no per-nurse baseline "
                  "state. This is a negative result and it stays in the report.", ""]
    return lines


def write_json(b: Dict, report_dir: str, synthetic: bool = False) -> str:
    path = os.path.join(report_dir, "baseline_experiment.json")
    os.makedirs(report_dir, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({**b, "synthetic_data": bool(synthetic)}, fh, indent=2)
    return path


def main(argv=None) -> None:
    """Run only this experiment (minutes, not the hour the full run takes with the CNN):

        cd ml_model && python -m stress_ml.baseline --data /path/to/merged_data.csv
    """
    from . import data as data_mod
    from .features import windowed_features
    from .train import HERE, lgbm, log

    p = argparse.ArgumentParser(description=main.__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--data", help="path to merged_data.csv (default: download from Kaggle)")
    p.add_argument("--synthetic", action="store_true", help="use generated data (smoke test only)")
    p.add_argument("--window", type=int, help="window seconds (default: the served model's, from metadata.json)")
    p.add_argument("--warmups", type=int, nargs="+", default=[10, PREREGISTERED_WARMUP_MIN, 60])
    p.add_argument("--folds", type=int, default=0, help="GroupKFold folds (default 0 = leave-one-nurse-out)")
    p.add_argument("--max-rows", type=int)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--report-dir", default=os.path.join(os.path.dirname(HERE), "reports"))
    args = p.parse_args(argv)

    window = args.window
    if window is None:
        with open(os.path.join(HERE, "artifacts", "metadata.json"), encoding="utf-8") as fh:
            window = int(json.load(fh)["window_seconds"])
    path = args.data
    if args.synthetic:
        from .synthetic import make
        os.makedirs(os.path.join(HERE, ".cache"), exist_ok=True)
        path = os.path.join(HERE, ".cache", "synthetic_merged_data.csv")
        make().to_csv(path, index=False)
    df = data_mod.load(path, max_rows=args.max_rows)
    log(f"{len(df):,} rows, {df['id'].nunique()} nurses, {window}s windows")
    b = run_experiment(windowed_features(df, window), window, lambda: lgbm(args.seed), args.warmups,
                       args.folds or None, log=log)
    path = write_json(b, args.report_dir, synthetic=args.synthetic)
    log(f"decision: {b['decision']['reason']} -> {'ADOPT' if b['decision']['adopt'] else 'do not adopt'}")
    log(f"wrote {path}")


if __name__ == "__main__":
    main()
