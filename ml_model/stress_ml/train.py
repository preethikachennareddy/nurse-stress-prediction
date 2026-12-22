"""
End-to-end training and evaluation.

    python -m stress_ml.train --data /path/to/merged_data.csv
    python -m stress_ml.train                   # downloads from Kaggle (kagglehub)
    python -m stress_ml.train --synthetic       # smoke test on fake data

Run from the ml_model/ directory. Steps:

 1. Reproduce the original setup (one model per raw 32 Hz row, random row
    split) and score the same model with nurses held out, to show how much
    the random split overstated accuracy.
 2. Window-size ablation for LightGBM on the streaming feature set, with
    leave-one-nurse-out (LONO) cross-validation.
 3. LightGBM vs Random Forest vs 1D-CNN (PyTorch) at the chosen window size.
 3b. Personalised-baseline experiment (stress_ml/baseline.py): the same LONO
    CV with features relative to each nurse's running baseline, and a decision
    against a rule fixed in advance. Does not change the served model.
 3c. Calibration (temperature vs isotonic, nested by nurse) and alert rules
    (K consecutive windows + hysteresis) evaluated on held-out nurses.
 4. Feature importance: permutation importance on held-out nurses (single
    features and whole signals) and SHAP values from the final model.
 5. Train the final LightGBM on all nurses and export it for serving:
    artifacts/model.txt, artifacts/metadata.json (feature contract, window
    size, CV metrics, drift reference distributions).
 6. Write reports/model_report.md, reports/results.json, reports/baseline_experiment.json
    and SVG figures.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from . import data as data_mod
from . import evaluate as ev
from . import quality
from .features import CHANNELS, FEATURE_NAMES, windowed_features

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # ml_model/
DRIFT_FEATURES = ("hr_mean", "eda_mean", "temp_mean", "acc_mean")


def log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def lgbm(seed: int = 42):
    from lightgbm import LGBMClassifier

    return LGBMClassifier(
        objective="multiclass", n_estimators=300, learning_rate=0.05, num_leaves=31,
        min_child_samples=50, subsample=0.8, subsample_freq=1, colsample_bytree=0.8,
        class_weight="balanced", random_state=seed, verbose=-1)


def random_forest(seed: int = 42):
    from sklearn.ensemble import RandomForestClassifier

    return RandomForestClassifier(n_estimators=300, min_samples_leaf=5, class_weight="balanced_subsample",
                                  n_jobs=-1, random_state=seed)


def short(m: dict) -> dict:
    return {k: round(m[k], 4) for k in ("macro_f1", "accuracy", "balanced_accuracy",
                                         "per_nurse_macro_f1_mean", "per_nurse_macro_f1_std")}


# ---------------------------------------------------------------- step 1
def row_level_comparison(df: pd.DataFrame, max_rows: int, folds, seed: int) -> dict:
    """The original approach: one prediction per raw sample, random split."""
    from sklearn.model_selection import train_test_split

    rng = np.random.default_rng(seed)
    idx = rng.choice(len(df), size=min(max_rows, len(df)), replace=False)
    s = df.iloc[np.sort(idx)]
    x = s[["X", "Y", "Z", "HR", "TEMP", "EDA"]]
    y = s["label"].to_numpy()
    groups = s["id"].to_numpy()

    tr, te = train_test_split(np.arange(len(s)), test_size=0.2, random_state=seed, stratify=y)
    m = lgbm(seed).fit(x.iloc[tr], y[tr])
    random_split = ev.summarize(y[te], ev.proba_3(m, x.iloc[te]), groups[te])
    nurse_split = ev.summarize(y, ev.cross_val_predict(lambda: lgbm(seed), x, y, groups, folds), groups)
    return {"rows_sampled": int(len(s)), "random_split": short(random_split),
            "nurse_split": short(nurse_split)}


def build_metadata(x: pd.DataFrame, oof_pred: np.ndarray, version: str, window_s: int, trained_at,
                   nurses, synthetic: bool, evaluation: dict, calibration: dict = None,
                   alerting: dict = None) -> dict:
    """Serving contract + drift reference that ships next to model.txt."""
    reference = {
        # Drift is judged against what the model predicts on unseen nurses,
        # and the feature distributions it was trained on.
        "class_share": (np.bincount(oof_pred, minlength=3) / len(oof_pred)).tolist(),
        "features": {},
    }
    for f in DRIFT_FEATURES:
        edges = np.unique(np.quantile(x[f], np.linspace(0, 1, 11)))
        share = np.bincount(np.searchsorted(edges[1:-1], x[f].to_numpy(), side="right"),
                            minlength=len(edges) - 1) / len(x)
        reference["features"][f] = {"edges": edges.tolist(), "share": share.tolist()}
    return {
        "model_version": version,
        "model_type": "lightgbm-multiclass",
        "trained_at": trained_at.isoformat(timespec="seconds"),
        "window_seconds": int(window_s),
        "feature_names": list(FEATURE_NAMES),
        "classes": {"0": "no_stress", "1": "moderate_stress", "2": "high_stress"},
        "training_windows": int(len(x)),
        "nurses": list(nurses),
        "synthetic_data": bool(synthetic),
        "evaluation": evaluation,
        "calibration": calibration or {"method": "none"},
        "alerting": alerting,
        "reference": reference,
    }


# ---------------------------------------------------------------- main
def run(args) -> dict:
    t0 = time.time()
    rng = np.random.default_rng(args.seed)
    os.makedirs(args.out, exist_ok=True)
    os.makedirs(os.path.join(args.report_dir, "figures"), exist_ok=True)

    if args.synthetic:
        from .synthetic import make
        path = os.path.join(args.cache_dir, "synthetic_merged_data.csv")
        os.makedirs(args.cache_dir, exist_ok=True)
        make().to_csv(path, index=False)
        args.data = path
    log(f"loading {args.data or 'Kaggle dataset'}")
    df = data_mod.load(args.data, max_rows=args.max_rows)
    df, quality_report = quality.check_raw(df)  # drop what the live pipeline would dead-letter
    log(f"data contract v{quality_report['contract_version']}: dropped {quality_report['rows_dropped']:,} of "
        f"{quality_report['rows_in']:,} rows {quality_report['failures_by_rule'] or ''}")
    nurses = sorted(df["id"].unique())
    log(f"{len(df):,} rows, {len(nurses)} nurses, label counts {df['label'].value_counts().sort_index().to_dict()}")
    folds = args.folds or None
    cv_name = "leave-one-nurse-out" if not folds else f"{folds}-fold grouped by nurse"

    results: dict = {
        "dataset": {"rows": int(len(df)), "nurses": nurses, "synthetic": bool(args.synthetic),
                    "label_counts": {int(k): int(v) for k, v in df["label"].value_counts().sort_index().items()}},
        "cv": cv_name,
        "data_quality": quality_report,
    }

    # 1. Row-level: random split vs nurse split
    log("step 1/8: original row-level model, random split vs nurse split")
    results["row_level"] = row_level_comparison(df, args.row_sample, folds, args.seed)
    log(f"  random split macro-F1 {results['row_level']['random_split']['macro_f1']:.3f} | "
        f"nurse split {results['row_level']['nurse_split']['macro_f1']:.3f}")

    # 2. Window ablation
    log(f"step 2/8: window ablation {args.windows} with LightGBM ({cv_name})")
    win_tables, ablation = {}, {}
    for w in args.windows:
        wt = quality.check_windows(windowed_features(df, w))
        wt = wt[wt["label_purity"] >= 0.9].reset_index(drop=True)
        win_tables[w] = wt
        y, g = wt["label"].to_numpy(), wt["id"].to_numpy()
        proba = ev.cross_val_predict(lambda: lgbm(args.seed), wt[list(FEATURE_NAMES)], y, g, folds)
        ablation[w] = {"windows": int(len(wt)), **short(ev.summarize(y, proba, g))}
        log(f"  {w:>3}s: {len(wt):,} windows, macro-F1 {ablation[w]['macro_f1']:.3f}, "
            f"per-nurse {ablation[w]['per_nurse_macro_f1_mean']:.3f} ± {ablation[w]['per_nurse_macro_f1_std']:.3f}")
    results["window_ablation"] = {str(k): v for k, v in ablation.items()}

    if args.deploy_window:
        w = args.deploy_window
        if w not in win_tables:
            win_tables[w] = windowed_features(df, w).query("label_purity >= 0.9").reset_index(drop=True)
    else:
        best = max(v["macro_f1"] for v in ablation.values())
        # Smallest window within 0.01 of the best: shorter windows mean fresher scores.
        w = min(k for k, v in ablation.items() if v["macro_f1"] >= best - 0.01)
    results["deploy_window_seconds"] = int(w)
    log(f"  deploy window: {w}s")

    wt = win_tables[w]
    x = wt[list(FEATURE_NAMES)]
    y = wt["label"].to_numpy()
    g = wt["id"].to_numpy()

    # 3. Model comparison at the deploy window
    log("step 3/8: model comparison")
    models = {}
    groups_cols = {c: [f"{c.lower()}_{s}" for s in ("mean", "std", "min", "max")] for c in CHANNELS}
    single_cols = {f: [f] for f in FEATURE_NAMES}
    perm_signal, perm_feature = [], []

    def collect_importance(fold, model, tr, te):
        perm_signal.append(ev.permutation_importance(model, x.iloc[te], y[te], groups_cols, rng))
        perm_feature.append(ev.permutation_importance(model, x.iloc[te], y[te], single_cols, rng, repeats=1))

    oof = {}
    t = time.time()
    oof["lightgbm"] = ev.cross_val_predict(lambda: lgbm(args.seed), x, y, g, folds, on_fold=collect_importance)
    models["lightgbm"] = {**ev.summarize(y, oof["lightgbm"], g), "train_seconds": round(time.time() - t, 1)}
    t = time.time()
    oof["random_forest"] = ev.cross_val_predict(lambda: random_forest(args.seed), x, y, g, folds)
    models["random_forest"] = {**ev.summarize(y, oof["random_forest"], g), "train_seconds": round(time.time() - t, 1)}
    models["majority_class"] = ev.majority_baseline(y, g, folds)

    if not args.no_cnn:
        from .cnn import CNNClassifier, CNNConfig
        from .sequences import build

        log("  building raw-signal windows for the CNN")
        seq = build(df, wt, w)
        cfg = CNNConfig(epochs=args.cnn_epochs, seed=args.seed)
        n_params = {}

        def make_cnn():
            return CNNClassifier(cfg)

        def note_params(fold, model, tr, te):
            n_params["n"] = model.n_parameters()
            log(f"    CNN fold {fold + 1} done")

        t = time.time()
        oof["cnn_1d"] = ev.cross_val_predict(make_cnn, seq, y, g, folds, on_fold=note_params)
        models["cnn_1d"] = {**ev.summarize(y, oof["cnn_1d"], g), "train_seconds": round(time.time() - t, 1),
                            "parameters": n_params.get("n"), "input_shape": list(seq.shape[1:]),
                            "epochs": cfg.epochs}
    for name, m in models.items():
        log(f"  {name:<15} macro-F1 {m['macro_f1']:.3f}  acc {m['accuracy']:.3f}  "
            f"per-nurse {m['per_nurse_macro_f1_mean']:.3f} ± {m['per_nurse_macro_f1_std']:.3f}")
    results["models"] = models

    all_windows = windowed_features(df, w)  # every full window, labelled or not (what Flink scores)

    # 3a. Calibration and alerts (both on held-out nurses)
    from . import alerts as al
    from . import calibration as cal_mod
    log("step 4/8: calibration (nested by nurse) and alert evaluation on held-out nurses")
    calib = cal_mod.evaluate(y, oof["lightgbm"], g)
    calib.pop("_nested_probabilities")
    log(f"  Brier {calib['uncalibrated']['brier']:.4f} uncalibrated -> " + ", ".join(
        f"{k} {v['brier']:.4f}" for k, v in calib["methods"].items()) + f"; chosen: {calib['chosen']}")
    results["calibration"] = calib

    def calibrate_without(nurse, proba):
        if calib["chosen"] == "none":
            return proba
        keep = g != nurse
        return cal_mod.apply_metadata(cal_mod.FITTERS[calib["chosen"]](y[keep], oof["lightgbm"][keep]), proba)

    p_high_all = al.held_out_all_windows(all_windows, (all_windows["label_purity"] >= 0.9).to_numpy(),
                                         FEATURE_NAMES, lambda: lgbm(args.seed), ev.proba_3, calibrate_without)
    results["alerts"] = al.evaluate(all_windows, p_high_all, w)
    nested_alerts = results["alerts"]["nested_held_out"]
    log(f"  alerts: deployed {results['alerts']['deployed']}; held-out: "
        f"{nested_alerts['alerts_per_nurse_hour']} alerts/nurse-hour, recall {nested_alerts['episode_recall']}, "
        f"precision {nested_alerts['alert_precision']}")

    # 3b. Personalised baselines (experiment; the served features are unchanged)
    if getattr(args, "baseline_warmups", None):
        from .baseline import run_experiment, write_json
        log(f"step 5/8: personalised-baseline experiment, warm-ups {args.baseline_warmups} min")
        results["personal_baseline"] = run_experiment(all_windows, w, lambda: lgbm(args.seed),
                                                      args.baseline_warmups, folds, log=log)
        write_json(results["personal_baseline"], args.report_dir, synthetic=args.synthetic)
        log(f"  decision: {results['personal_baseline']['decision']['reason']}")

    # 4. Importance
    log("step 6/8: feature importance")
    results["importance"] = {
        "permutation_by_signal": {k: float(np.mean([d[k] for d in perm_signal])) for k in groups_cols},
        "permutation_by_feature": {k: float(np.mean([d[k] for d in perm_feature])) for k in single_cols},
    }

    # 5. Final model
    log("step 7/8: final model on all nurses")
    final = lgbm(args.seed).fit(x, y)
    booster = final.booster_
    sample = x.sample(min(5000, len(x)), random_state=args.seed)
    contrib = booster.predict(sample, pred_contrib=True).reshape(len(sample), 3, len(FEATURE_NAMES) + 1)
    shap_abs = np.abs(contrib[:, :, :-1]).sum(axis=1).mean(axis=0)
    results["importance"]["shap_mean_abs"] = {f: float(v) for f, v in zip(FEATURE_NAMES, shap_abs, strict=True)}

    model_txt = os.path.join(args.out, "model.txt")
    booster.save_model(model_txt)
    digest = hashlib.sha256(open(model_txt, "rb").read()).hexdigest()[:8]
    trained_at = datetime.now(timezone.utc)
    version = f"lgbm-w{w}-{trained_at:%Y%m%d}-{digest}"
    if args.synthetic:
        version = "SYNTHETIC-" + version  # never mistake a smoke-test model for a real one

    metadata = build_metadata(
        x, oof["lightgbm"].argmax(1), version=version, window_s=w, trained_at=trained_at, nurses=nurses,
        synthetic=args.synthetic, evaluation={"cv": cv_name, **short(models["lightgbm"])},
        calibration=calib["exported"],
        alerting={**results["alerts"]["deployed"], "source": "reports/results.json (alerts)"})
    with open(os.path.join(args.out, "metadata.json"), "w", encoding="utf-8") as fh:
        json.dump(metadata, fh, indent=2)
    results["model_version"] = version
    results["elapsed_minutes"] = round((time.time() - t0) / 60, 1)

    # 6. Report
    log("step 8/8: report")
    from .report import write_report
    with open(os.path.join(args.report_dir, "results.json"), "w", encoding="utf-8") as fh:
        json.dump(results, fh, indent=2)
    write_report(results, args.report_dir)
    log(f"done in {results['elapsed_minutes']} min -> {args.out}, {args.report_dir}")
    print_summary(results)
    return results


def print_summary(r: dict) -> None:
    print("\n" + "=" * 72)
    print("RESULTS SUMMARY (paste this back)")
    print("=" * 72)
    print(f"data: {r['dataset']['rows']:,} rows, {len(r['dataset']['nurses'])} nurses, "
          f"synthetic={r['dataset']['synthetic']}   cv: {r['cv']}")
    rl = r["row_level"]
    print(f"row-level LightGBM ({rl['rows_sampled']:,} rows): random split macro-F1 "
          f"{rl['random_split']['macro_f1']:.3f} (acc {rl['random_split']['accuracy']:.3f})  ->  "
          f"nurse split {rl['nurse_split']['macro_f1']:.3f} (acc {rl['nurse_split']['accuracy']:.3f})")
    print("window ablation (LightGBM): " + ", ".join(
        f"{k}s={v['macro_f1']:.3f}" for k, v in r["window_ablation"].items()))
    print(f"deploy window: {r['deploy_window_seconds']}s")
    for name, m in r["models"].items():
        print(f"  {name:<15} macro-F1 {m['macro_f1']:.3f}  acc {m['accuracy']:.3f}  bal-acc "
              f"{m['balanced_accuracy']:.3f}  per-nurse {m['per_nurse_macro_f1_mean']:.3f} ± "
              f"{m['per_nurse_macro_f1_std']:.3f}")
    if "personal_baseline" in r:
        print("personalised baselines: " + r["personal_baseline"]["decision"]["reason"] + " -> "
              + ("ADOPT" if r["personal_baseline"]["decision"]["adopt"] else "do not adopt"))
    imp = r["importance"]["permutation_by_signal"]
    print("signal importance (macro-F1 drop): " + ", ".join(
        f"{k}={v:.3f}" for k, v in sorted(imp.items(), key=lambda kv: -kv[1])))
    shap = r["importance"]["shap_mean_abs"]
    print("top SHAP features: " + ", ".join(
        f"{k}" for k, _ in sorted(shap.items(), key=lambda kv: -kv[1])[:5]))
    print(f"model: {r['model_version']}   runtime: {r['elapsed_minutes']} min")
    print("=" * 72)


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--data", help="path to merged_data.csv (default: download from Kaggle)")
    p.add_argument("--synthetic", action="store_true", help="use generated data (smoke test only)")
    p.add_argument("--windows", type=int, nargs="+", default=[10, 30, 60])
    p.add_argument("--deploy-window", type=int, help="force the served window size (seconds)")
    p.add_argument("--folds", type=int, default=0, help="GroupKFold folds (default 0 = leave-one-nurse-out)")
    p.add_argument("--no-cnn", action="store_true")
    p.add_argument("--baseline-warmups", type=int, nargs="*", default=[10, 30, 60],
                   help="warm-ups (minutes) for the personalised-baseline experiment; none to skip it")
    p.add_argument("--cnn-epochs", type=int, default=15)
    p.add_argument("--row-sample", type=int, default=500_000, help="rows for the row-level comparison")
    p.add_argument("--max-rows", type=int, help="read only the first N rows (debugging)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default=os.path.join(HERE, "artifacts"))
    p.add_argument("--report-dir", default=os.path.join(os.path.dirname(HERE), "reports"))
    p.add_argument("--cache-dir", default=os.path.join(HERE, ".cache"))
    p.add_argument("--mlflow", action="store_true",
                   help="log the run to MLflow and register the model as a new version of 'nurse-stress'")
    p.add_argument("--mlflow-uri", help="tracking URI (default: ml_model/mlflow.db, or MLFLOW_TRACKING_URI)")
    args = p.parse_args(argv)
    results = run(args)
    if args.mlflow or args.mlflow_uri:
        from .tracking import default_uri, log_training_run
        uri = args.mlflow_uri or default_uri()
        run_id, version = log_training_run(results, vars(args), args.out, args.report_dir, uri)
        log(f"MLflow: run {run_id}, registered nurse-stress version {version} ({uri}). Serve it with: "
            f"python scripts/promote_model.py --alias challenger --version {version}")
    update_readme(args.report_dir)


def update_readme(report_dir: str) -> None:
    """After a run that wrote the repository's reports/, refresh the README results block."""
    root = os.path.dirname(HERE)
    if os.path.abspath(report_dir) != os.path.join(root, "reports"):
        return
    import subprocess
    script = os.path.join(root, "scripts", "update_readme_results.py")
    subprocess.run([sys.executable, script], check=False)


if __name__ == "__main__":
    sys.exit(main())
