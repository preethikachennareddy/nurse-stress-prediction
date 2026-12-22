"""Calibration (stress_ml/calibration.py) and the API's copy of the serving arithmetic."""
import importlib.util
import json
import os
import shutil

import numpy as np
import pytest

from stress_ml import calibration as cal

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_spec = importlib.util.spec_from_file_location("api_calibration", os.path.join(ROOT, "api", "app", "calibration.py"))
api_cal = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(api_cal)


def _overconfident(n=6000, nurses=6, seed=0):
    """True probabilities from a Dirichlet; the 'model' reports them sharpened (p^3, renormalised)."""
    rng = np.random.default_rng(seed)
    true = rng.dirichlet([1, 1, 1], n)
    y = np.array([rng.choice(3, p=t) for t in true])
    sharp = true ** 3
    return y, sharp / sharp.sum(1, keepdims=True), np.repeat(np.arange(nurses), n // nurses)


def test_metrics_on_known_inputs():
    y = np.array([0, 1, 2])
    assert cal.brier(y, np.eye(3)[y]) == 0
    assert cal.brier(y, np.full((3, 3), 1 / 3)) == pytest.approx(2 / 3)
    hit = np.array([1, 0, 1, 0], dtype=float)
    assert cal.ece(hit, np.array([0.5, 0.5, 0.5, 0.5])) == 0
    assert cal.ece(hit, np.array([1.0, 1.0, 1.0, 1.0])) == pytest.approx(0.5)


def test_temperature_scaling_fixes_overconfidence_on_held_out_groups():
    y, p, g = _overconfident()
    t = cal.fit_temperature(y, p)["temperature"]
    assert t > 2  # p^3 needs T near 3 to undo
    r = cal.evaluate(y, p, g)
    assert r["chosen"] in ("temperature", "isotonic")
    assert r["methods"]["temperature"]["ece_high"] < r["uncalibrated"]["ece_high"] / 2
    assert r["methods"][r["chosen"]]["brier_high"] < r["uncalibrated"]["brier_high"]
    assert r["exported"]["method"] == r["chosen"]


def test_already_calibrated_probabilities_are_served_raw_or_barely_changed():
    rng = np.random.default_rng(1)
    p = rng.dirichlet([1, 1, 1], 6000)
    y = np.array([rng.choice(3, p=t) for t in p])
    r = cal.evaluate(y, p, np.repeat(np.arange(6), 1000))
    if r["chosen"] != "none":
        assert abs(r["methods"][r["chosen"]]["brier_high"] - r["uncalibrated"]["brier_high"]) < 0.005


@pytest.mark.parametrize("method", ["temperature", "isotonic"])
def test_api_applies_exactly_what_training_exported(method):
    y, p, _ = _overconfident(1200)
    exported = json.loads(json.dumps(cal.FITTERS[method](y, p)))  # round-trip through metadata.json
    q_train = cal.apply_metadata(exported, p)
    q_api = api_cal.apply(exported, p)
    np.testing.assert_allclose(q_api, q_train, rtol=0, atol=1e-12)
    np.testing.assert_allclose(q_api.sum(1), 1, atol=1e-9)
    assert np.array_equal(api_cal.apply(None, p), p) and np.array_equal(api_cal.apply({"method": "none"}, p), p)


def test_served_model_returns_calibrated_probabilities(tmp_path):
    from api.app.model import StressModel

    src = os.path.join(ROOT, "ml_model", "artifacts")
    shutil.copy(os.path.join(src, "model.txt"), tmp_path / "model.txt")
    md = json.load(open(os.path.join(src, "metadata.json")))
    plain = StressModel.load(src)
    md["calibration"] = {"method": "temperature", "temperature": 2.5}
    (tmp_path / "metadata.json").write_text(json.dumps(md))
    calibrated = StressModel.load(str(tmp_path))
    feats = {f: 1.0 for f in md["feature_names"]}
    raw = np.array([list(plain.predict_proba(feats).values())]) if plain.calibration["method"] == "none" else None
    got = np.array(list(calibrated.predict_proba(feats).values()))
    np.testing.assert_allclose(got, api_cal.apply(md["calibration"], raw)[0], atol=1e-12)
    assert got.max() < raw.max()  # T > 1 softens
