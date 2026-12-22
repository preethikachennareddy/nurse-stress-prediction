"""Writes reports/model_report.md and SVG figures from results.json."""
from __future__ import annotations

import os

import numpy as np

BLUE, ORANGE = "#257de0", "#f47230"
SEQ = ["#ffffff", "#cce3fd", "#84b9f3", "#338ced", "#2370cd", "#0f4a96"]
TEXT, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
CLASS_NAMES = ["no stress", "moderate", "high"]
MODEL_NAMES = {"lightgbm": "LightGBM", "random_forest": "Random Forest", "cnn_1d": "1D-CNN (PyTorch)",
               "majority_class": "Majority class"}


def _plt():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({
        "font.size": 10, "axes.edgecolor": MUTED, "axes.labelcolor": TEXT, "xtick.color": MUTED,
        "ytick.color": MUTED, "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
        "svg.fonttype": "none", "figure.dpi": 100,
    })
    return plt


def _quality_lines(q):
    """What the data contract (schemas/data_contract.json) dropped before training."""
    if not q:
        return []
    rules = ", ".join(f"`{k}` {v:,}" for k, v in sorted(q["failures_by_rule"].items())) or "none"
    return [f"Data contract v{q['contract_version']}: {q['rows_dropped']:,} of {q['rows_in']:,} rows "
            f"({100 * q['fraction_dropped']:.2f}%) were outside the live pipeline's event rules and were dropped, "
            f"as Flink would dead-letter them. By rule: {rules}. See docs/data-contract.md.", ""]


def _save(fig, path):
    fig.tight_layout()
    fig.savefig(path, format="svg", bbox_inches="tight")


def _bar_labels(ax, bars, fmt="{:.2f}", horizontal=False):
    for b in bars:
        v = b.get_width() if horizontal else b.get_height()
        if horizontal:
            ax.text(v + 0.005, b.get_y() + b.get_height() / 2, fmt.format(v), va="center", color=TEXT, fontsize=9)
        else:
            ax.text(b.get_x() + b.get_width() / 2, v + 0.01, fmt.format(v), ha="center", color=TEXT, fontsize=9)


def figures(r: dict, fig_dir: str) -> dict:
    plt = _plt()
    out = {}

    # 1. Random split vs nurse split
    rl = r["row_level"]
    fig, ax = plt.subplots(figsize=(5.2, 3.2))
    vals = [rl["random_split"]["macro_f1"], rl["nurse_split"]["macro_f1"]]
    bars = ax.bar(["Random row split\n(original setup)", "Unseen nurses\n(leave-one-nurse-out)"], vals,
                  color=BLUE, width=0.45)
    _bar_labels(ax, bars)
    ax.set_ylim(0, 1.05)
    ax.set_ylabel("Macro-F1")
    ax.set_title("Same model, two ways to split the data", color=TEXT, loc="left")
    ax.grid(axis="x", visible=False)
    out["split"] = "figures/split_comparison.svg"
    _save(fig, os.path.join(fig_dir, "split_comparison.svg"))
    plt.close(fig)

    # 2. Window ablation
    ab = r["window_ablation"]
    fig, ax = plt.subplots(figsize=(5.2, 3.0))
    ks = list(ab.keys())
    bars = ax.bar([f"{k}s" for k in ks], [ab[k]["macro_f1"] for k in ks], color=BLUE, width=0.45)
    _bar_labels(ax, bars)
    ax.set_ylim(0, max(v["macro_f1"] for v in ab.values()) * 1.25)
    ax.set_ylabel("Macro-F1 (unseen nurses)")
    ax.set_xlabel("Window length")
    ax.set_title("LightGBM by window length", color=TEXT, loc="left")
    ax.grid(axis="x", visible=False)
    out["ablation"] = "figures/window_ablation.svg"
    _save(fig, os.path.join(fig_dir, "window_ablation.svg"))
    plt.close(fig)

    # 3. Model comparison
    models = r["models"]
    names = [n for n in ("majority_class", "random_forest", "lightgbm", "cnn_1d") if n in models]
    fig, ax = plt.subplots(figsize=(5.8, 0.55 * len(names) + 1.2))
    vals = [models[n]["macro_f1"] for n in names]
    bars = ax.barh([MODEL_NAMES[n] for n in names], vals, color=BLUE, height=0.5)
    _bar_labels(ax, bars, horizontal=True)
    ax.set_xlim(0, max(vals) * 1.2)
    ax.set_xlabel("Macro-F1 (unseen nurses)")
    ax.set_title(f"Models at {r['deploy_window_seconds']}s windows", color=TEXT, loc="left")
    ax.grid(axis="y", visible=False)
    out["models"] = "figures/model_comparison.svg"
    _save(fig, os.path.join(fig_dir, "model_comparison.svg"))
    plt.close(fig)

    # 4. Per-nurse F1: LightGBM vs CNN
    series = [("lightgbm", BLUE)] + ([("cnn_1d", ORANGE)] if "cnn_1d" in models else [])
    nurses = sorted(models["lightgbm"]["per_nurse"].keys())
    fig, ax = plt.subplots(figsize=(max(6, 0.45 * len(nurses) + 2), 3.4))
    width = 0.8 / len(series)
    x = np.arange(len(nurses))
    for i, (name, color) in enumerate(series):
        ax.bar(x + (i - (len(series) - 1) / 2) * width,
               [models[name]["per_nurse"][n]["macro_f1"] for n in nurses],
               width=width * 0.9, color=color, label=MODEL_NAMES[name])
    ax.set_xticks(x, nurses)
    ax.set_ylim(0, 1.05)
    ax.set_ylabel("Macro-F1")
    ax.set_xlabel("Held-out nurse")
    ax.set_title("Each nurse scored by a model that never saw them", color=TEXT, loc="left")
    ax.grid(axis="x", visible=False)
    ax.legend(frameon=False, loc="upper right", ncol=len(series))
    out["per_nurse"] = "figures/per_nurse_f1.svg"
    _save(fig, os.path.join(fig_dir, "per_nurse_f1.svg"))
    plt.close(fig)

    # 5. Signal importance
    imp = r["importance"]["permutation_by_signal"]
    items = sorted(imp.items(), key=lambda kv: kv[1])
    fig, ax = plt.subplots(figsize=(5.2, 2.6))
    bars = ax.barh([k for k, _ in items], [v for _, v in items], color=BLUE, height=0.5)
    _bar_labels(ax, bars, fmt="{:.3f}", horizontal=True)
    ax.set_xlim(min(0, min(imp.values())), max(max(imp.values()) * 1.3, 0.01))
    ax.set_xlabel("Drop in macro-F1 when the signal is shuffled")
    ax.set_title("Which signals matter (held-out nurses)", color=TEXT, loc="left")
    ax.grid(axis="y", visible=False)
    out["importance"] = "figures/signal_importance.svg"
    _save(fig, os.path.join(fig_dir, "signal_importance.svg"))
    plt.close(fig)

    # 6. Confusion matrix (row-normalised)
    from matplotlib.colors import LinearSegmentedColormap

    cm = np.asarray(models["lightgbm"]["confusion_matrix"], dtype=float)
    norm = cm / np.maximum(cm.sum(axis=1, keepdims=True), 1)
    fig, ax = plt.subplots(figsize=(4.2, 3.6))
    ax.imshow(norm, cmap=LinearSegmentedColormap.from_list("seq", SEQ), vmin=0, vmax=1)
    for i in range(3):
        for j in range(3):
            ax.text(j, i, f"{norm[i, j]:.2f}\n({int(cm[i, j]):,})", ha="center", va="center", fontsize=8,
                    color="#ffffff" if norm[i, j] > 0.55 else TEXT)
    ax.set_xticks(range(3), CLASS_NAMES)
    ax.set_yticks(range(3), CLASS_NAMES)
    ax.set_xlabel("Predicted")
    ax.set_ylabel("Actual")
    ax.grid(False)
    ax.set_title("LightGBM, unseen nurses (row share)", color=TEXT, loc="left")
    out["confusion"] = "figures/confusion_lightgbm.svg"
    _save(fig, os.path.join(fig_dir, "confusion_lightgbm.svg"))
    plt.close(fig)

    # 7. Reliability of P(high stress), before/after calibration (held-out nurses)
    if "calibration" in r:
        c = r["calibration"]
        fig, ax = plt.subplots(figsize=(4.4, 4.0))
        ax.plot([0, 1], [0, 1], color=MUTED, linewidth=1, linestyle="--", label="perfect")
        series = [("uncalibrated", c["uncalibrated"], MUTED)]
        if c["chosen"] != "none":
            series.append((f"{c['chosen']} (nested)", c["methods"][c["chosen"]], BLUE))
        for name, m, color in series:
            rel = m["reliability_high"]
            pts = [(a, b) for a, b in zip(rel["bin_mean_predicted"], rel["bin_observed"], strict=True) if a is not None]
            ax.plot([a for a, _ in pts], [b for _, b in pts], marker="o", color=color, linewidth=1.8,
                    label=f"{name}: ECE {m['ece_high']:.3f}")
        ax.set_xlim(0, 1)
        ax.set_ylim(0, 1)
        ax.set_xlabel("Predicted P(high stress)")
        ax.set_ylabel("Observed share high stress")
        ax.set_title("Reliability, held-out nurses", color=TEXT, loc="left")
        ax.legend(frameon=False, loc="upper left", fontsize=8)
        out["reliability"] = "figures/reliability_high.svg"
        _save(fig, os.path.join(fig_dir, "reliability_high.svg"))
        plt.close(fig)

    # 8. Alert trade-off: alerts per nurse-hour vs episode recall, one line per K
    if "alerts" in r:
        a = r["alerts"]
        fig, ax = plt.subplots(figsize=(5.6, 3.6))
        palette = ["#cce3fd", "#84b9f3", "#338ced", "#2370cd", "#0f4a96"]
        ks = sorted({t["k_on"] for t in a["tradeoff"]})
        for i, k in enumerate(ks):
            rows = sorted((t for t in a["tradeoff"] if t["k_on"] == k and t["episode_recall"] is not None),
                          key=lambda t: t["threshold_on"])
            ax.plot([t["alerts_per_nurse_hour"] for t in rows], [t["episode_recall"] for t in rows], marker="o",
                    markersize=3, linewidth=1.5, color=palette[i % len(palette)], label=f"K = {k}")
        d = a["deployed"]
        chosen = next(t for t in a["tradeoff"] if t["k_on"] == d["k_on"] and t["threshold_on"] == d["threshold_on"])
        if chosen["episode_recall"] is not None:
            ax.scatter([chosen["alerts_per_nurse_hour"]], [chosen["episode_recall"]], s=80, facecolors="none",
                       edgecolors=ORANGE, linewidths=2, zorder=5, label="deployed")
        ax.axvline(a.get("budget_alerts_per_nurse_hour", 1.0), color=MUTED, linestyle="--", linewidth=1)
        ax.set_xlabel("Alerts per nurse-hour")
        ax.set_ylabel("High-stress episodes caught")
        ax.set_ylim(0, 1.05)
        ax.set_title("Alert rule trade-off (all nurses, held-out scores)", color=TEXT, loc="left")
        ax.legend(frameon=False, fontsize=8, ncol=2)
        out["alerts"] = "figures/alert_tradeoff.svg"
        _save(fig, os.path.join(fig_dir, "alert_tradeoff.svg"))
        plt.close(fig)
    return out


def write_report(r: dict, report_dir: str) -> None:
    figs = figures(r, os.path.join(report_dir, "figures"))
    rl = r["row_level"]
    models = r["models"]
    lines = [
        "# Model report",
        "",
        f"Generated by `python -m stress_ml.train`. Model **{r['model_version']}**.",
        "",
    ]
    if r["dataset"]["synthetic"]:
        lines += ["> **Synthetic data.** These numbers come from generated data and only show that the "
                  "pipeline runs. Re-run with the real dataset.", ""]
    lines += [
        f"Data: {r['dataset']['rows']:,} sensor rows (32 Hz) from {len(r['dataset']['nurses'])} nurses. "
        f"Evaluation: **{r['cv']}** cross-validation, i.e. every score below is on nurses the model "
        "did not see during training.",
        "",
        *_quality_lines(r.get("data_quality")),
        "## 1. Random splits overstate accuracy",
        "",
        "The original model scored single 32 Hz rows and was evaluated on a random 80/20 row split. "
        "Neighbouring rows are near-identical and share a label, so the test set was mostly copies of "
        "training rows. The same model evaluated on held-out nurses:",
        "",
        "| Evaluation | Macro-F1 | Accuracy |",
        "|---|---|---|",
        f"| Random row split (original) | {rl['random_split']['macro_f1']:.3f} | {rl['random_split']['accuracy']:.3f} |",
        f"| Held-out nurses | {rl['nurse_split']['macro_f1']:.3f} | {rl['nurse_split']['accuracy']:.3f} |",
        "",
        f"![split]({figs['split']})",
        "",
        "## 2. Window length",
        "",
        "The streaming job scores tumbling event-time windows. Features per window: mean, std, min, max "
        "of EDA, HR, skin temperature and accelerometer magnitude (16 features, identical in Python "
        "and in the Flink job).",
        "",
        "| Window | Windows | Macro-F1 | Per-nurse macro-F1 |",
        "|---|---|---|---|",
    ]
    for k, v in r["window_ablation"].items():
        lines.append(f"| {k}s | {v['windows']:,} | {v['macro_f1']:.3f} | "
                     f"{v['per_nurse_macro_f1_mean']:.3f} ± {v['per_nurse_macro_f1_std']:.3f} |")
    lines += ["", f"Deployed window: **{r['deploy_window_seconds']}s** (the smallest window within 0.01 "
              "macro-F1 of the best, because shorter windows give fresher scores).", "",
              f"![ablation]({figs['ablation']})", "",
              "## 3. Models", "",
              "| Model | Macro-F1 | Accuracy | Balanced acc. | Per-nurse macro-F1 | Train time |",
              "|---|---|---|---|---|---|"]
    for n in ("majority_class", "random_forest", "lightgbm", "cnn_1d"):
        if n in models:
            m = models[n]
            t = f"{m['train_seconds']}s" if "train_seconds" in m else "-"
            lines.append(f"| {MODEL_NAMES[n]} | {m['macro_f1']:.3f} | {m['accuracy']:.3f} | "
                         f"{m['balanced_accuracy']:.3f} | {m['per_nurse_macro_f1_mean']:.3f} ± "
                         f"{m['per_nurse_macro_f1_std']:.3f} | {t} |")
    if "cnn_1d" in models:
        c = models["cnn_1d"]
        lines += ["", f"The 1D-CNN reads the raw signals (input {c['input_shape'][0]} channels × "
                  f"{c['input_shape'][1]} steps at 4 Hz: accelerometer magnitude mean and std, EDA, HR, "
                  f"skin temperature), {c['parameters']:,} parameters, {c['epochs']} epochs, class-weighted "
                  "cross-entropy. LightGBM is served in the streaming pipeline because it works on the "
                  "same incremental window statistics Flink computes; the CNN would need the raw window "
                  "buffered in Flink state."]
    lines += ["", f"![models]({figs['models']})", "", f"![per nurse]({figs['per_nurse']})", "",
              f"![confusion]({figs['confusion']})", "",
              "## 4. Which signals matter", "",
              "Permutation importance on held-out nurses: shuffle one signal's four features together and "
              "measure the drop in macro-F1 (averaged over folds).", "",
              "| Signal | Macro-F1 drop |", "|---|---|"]
    for k, v in sorted(r["importance"]["permutation_by_signal"].items(), key=lambda kv: -kv[1]):
        lines.append(f"| {k} | {v:.3f} |")
    shap = sorted(r["importance"]["shap_mean_abs"].items(), key=lambda kv: -kv[1])[:8]
    lines += ["", f"![importance]({figs['importance']})", "",
              "Top features by mean |SHAP| in the final model: " + ", ".join(f"`{k}`" for k, _ in shap) + ".",
              ""]
    if "personal_baseline" in r:
        from .baseline import report_lines
        lines += report_lines(r["personal_baseline"], synthetic=r["dataset"]["synthetic"])
    if "calibration" in r:
        lines += calibration_lines(r, figs)
    lines += ["## Reproduce", "", "```bash", "cd ml_model", "pip install -r requirements.txt",
              "python -m stress_ml.train --data /path/to/merged_data.csv", "```", ""]
    with open(os.path.join(report_dir, "model_report.md"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))


def _fmt(v, pct=False, unit=""):
    if v is None:
        return "-"
    if pct:
        return f"{v:.0%}"
    if unit:
        return f"{v:.0f}{unit}"
    return f"{v:.2f}" if isinstance(v, float) else str(v)


def calibration_lines(r: dict, figs: dict) -> list:
    c, a = r["calibration"], r["alerts"]
    lines = ["## 6. Calibration", "",
             "Alerts threshold P(high stress), so the probability has to be trustworthy. Temperature scaling "
             "and per-class isotonic regression are each fit on out-of-fold predictions; the scores below are "
             "nested: every nurse's probabilities are calibrated by a calibrator fit on the other nurses only.", "",
             "| | Brier (3-class) | Brier P(high) | ECE P(high) | ECE top label | Log loss |", "|---|---|---|---|---|---|"]
    rows = [("Uncalibrated", c["uncalibrated"])] + [(k.capitalize(), v) for k, v in c["methods"].items()]
    for name, m in rows:
        lines.append(f"| {name} | {m['brier']:.4f} | {m['brier_high']:.4f} | {m['ece_high']:.4f} | "
                     f"{m['ece_top_label']:.4f} | {m['log_loss']:.4f} |")
    lines += ["", f"Served: **{c['chosen']}** (rule: {c['rule']}).", ""]
    if "reliability" in figs:
        lines += [f"![reliability]({figs['reliability']})", ""]
    n, d, nh = a["nested_held_out"], a["deployed"], a["without_hysteresis_at_deployed"]
    lines += ["## 7. Alerts", "",
              f"An alert opens when calibrated P(high stress) >= threshold for K consecutive windows and closes "
              f"after {d['k_off']} windows below threshold - {d['threshold_on'] - d['threshold_off']:.2f} "
              "(hysteresis). Ground truth: episodes of at least 2 consecutive high-stress windows. Every window "
              "of a held-out nurse is scored (not only label-pure ones), as Flink would.", "",
              f"Rule for choosing K and the threshold: {a['rule']}. The numbers below are nested: for each "
              "held-out nurse, K and the threshold were chosen on the other nurses.", "",
              "| | Alerts per nurse-hour | Episode recall | Alert precision | Time to alert (median / p90) |",
              "|---|---|---|---|---|",
              f"| Held-out nurses, nested choice | {_fmt(n['alerts_per_nurse_hour'])} | {_fmt(n['episode_recall'], True)} "
              f"| {_fmt(n['alert_precision'], True)} | {_fmt(n['time_to_alert_median_s'], unit=' s')} / "
              f"{_fmt(n['time_to_alert_p90_s'], unit=' s')} |",
              f"| Deployed setting, no hysteresis | {_fmt(nh['alerts_per_nurse_hour'])} | "
              f"{_fmt(nh['episode_recall'], True)} | {_fmt(nh['alert_precision'], True)} | "
              f"{_fmt(nh['time_to_alert_median_s'], unit=' s')} / {_fmt(nh['time_to_alert_p90_s'], unit=' s')} |",
              "", f"Deployed (chosen on all nurses): threshold {d['threshold_on']}, K = {d['k_on']}, off below "
              f"{d['threshold_off']} for {d['k_off']} windows. Flink reads these from `metadata.json` via the API.", ""]
    if "alerts" in figs:
        lines += [f"![alerts]({figs['alerts']})", ""]
    return lines
