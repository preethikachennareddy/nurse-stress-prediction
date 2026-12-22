"""End-to-end smoke test of the training pipeline on synthetic data."""
import argparse
import json

import numpy as np

from stress_ml import train
from stress_ml.cnn import CNNClassifier, CNNConfig
from stress_ml.features import FEATURE_NAMES


def test_training_pipeline_exports_servable_model(tmp_path):
    out, rep = tmp_path / "artifacts", tmp_path / "reports"
    r = train.run(argparse.Namespace(
        data=None, synthetic=True, windows=[30], deploy_window=None, folds=3, no_cnn=True, cnn_epochs=1,
        row_sample=20_000, max_rows=None, seed=1, out=str(out), report_dir=str(rep), baseline_warmups=[1],
        cache_dir=str(tmp_path / "cache")))
    md = json.loads((out / "metadata.json").read_text())
    assert md["feature_names"] == list(FEATURE_NAMES)
    assert md["window_seconds"] == 30 and md["model_version"].startswith("SYNTHETIC-")
    assert abs(sum(md["reference"]["class_share"]) - 1) < 1e-9
    assert (out / "model.txt").exists() and (rep / "model_report.md").exists()
    # Calibration and alert rule are exported for serving, and reported.
    assert md["calibration"]["method"] in ("none", "temperature", "isotonic")
    assert set(md["alerting"]) >= {"threshold_on", "threshold_off", "k_on", "k_off", "max_gap_ms"}
    assert md["alerting"]["threshold_off"] < md["alerting"]["threshold_on"]
    report = (rep / "model_report.md").read_text()
    assert "## 6. Calibration" in report and "## 7. Alerts" in report
    assert (rep / "figures" / "reliability_high.svg").exists() and (rep / "figures" / "alert_tradeoff.svg").exists()
    json.loads((rep / "results.json").read_text())["alerts"]["nested_held_out"]
    # Personalised-baseline experiment ran, was written, and is in the report.
    be = json.loads((rep / "baseline_experiment.json").read_text())
    assert be["synthetic_data"] is True and set(be["by_warmup_minutes"]) == {"1", "30"}
    assert be["by_warmup_minutes"]["1"]["share_scored_with_baseline"] > 0.5
    assert "## 5. Personalised baselines" in (rep / "model_report.md").read_text()
    # The random split must look better than the nurse split: that is the leakage we report.
    assert r["row_level"]["random_split"]["macro_f1"] > r["row_level"]["nurse_split"]["macro_f1"]
    # The README generator understands what training writes.
    import importlib.util
    import os
    spec = importlib.util.spec_from_file_location(
        "urr", os.path.join(os.path.dirname(os.path.dirname(__file__)), "scripts", "update_readme_results.py"))
    urr = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(urr)
    block = urr.render(json.loads((rep / "results.json").read_text()), None)
    assert "LightGBM **(served)**" in block and "**Synthetic data.**" in block
    # The run and the exported model go to MLflow, and the registered copy is the served files.
    import pytest
    pytest.importorskip("mlflow")
    from stress_ml import tracking
    uri = f"sqlite:///{tmp_path / 'mlflow.db'}"
    run_id, version = tracking.log_training_run(r, {"seed": 1, "folds": 3}, str(out), str(rep), uri)
    import mlflow
    logged = mlflow.MlflowClient(tracking_uri=uri).get_run(run_id).data
    assert logged.metrics["models.lightgbm.macro_f1"] == pytest.approx(r["models"]["lightgbm"]["macro_f1"])
    assert logged.params["folds"] == "3" and logged.tags["model_version"] == md["model_version"]
    got = tracking.download_version(version, str(tmp_path / "dl"), uri)
    assert open(os.path.join(got, "model.txt"), "rb").read() == (out / "model.txt").read_bytes()


def test_cnn_learns_an_easy_signal():
    rng = np.random.default_rng(0)
    y = rng.integers(0, 3, 300)
    x = rng.normal(0, 1, (300, 5, 40)).astype(np.float32)
    x[:, 3, :] += y[:, None] * 2.0  # HR channel carries the label
    m = CNNClassifier(CNNConfig(epochs=8, seed=0)).fit(x, y)
    assert (m.predict(x) == y).mean() > 0.9
