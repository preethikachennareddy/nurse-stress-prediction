"""The feature contract shared with the Flink job (see FeatureParityTest.java)."""
import json
import os

import numpy as np
import pandas as pd
import pytest

from stress_ml.features import FEATURE_NAMES, assign_windows, window_features, windowed_features

FIXTURE = os.path.join(os.path.dirname(__file__), "fixtures", "feature_parity.json")


def test_fixture_matches_reference_implementation():
    fx = json.load(open(FIXTURE))
    assert fx["feature_names"] == list(FEATURE_NAMES)
    for case in fx["cases"]:
        got = window_features(case["events"])
        for name in FEATURE_NAMES:
            assert got[name] == pytest.approx(case["expected"][name], rel=fx["tolerance"], abs=1e-9)


def test_vectorised_training_features_match_reference():
    """windowed_features (used for training) == window_features (mirrors Flink)."""
    rng = np.random.default_rng(1)
    n = 32 * 25
    df = pd.DataFrame({
        "id": ["A"] * n,
        "ts_ms": 1_600_000_000_000 + (np.arange(n) * 31.25).astype(np.int64),
        "X": rng.integers(-128, 128, n).astype(np.float32),
        "Y": rng.integers(-128, 128, n).astype(np.float32),
        "Z": rng.integers(-128, 128, n).astype(np.float32),
        "EDA": rng.random(n).astype(np.float32),
        "HR": (80 + rng.normal(0, 5, n)).astype(np.float32),
        "TEMP": (33 + rng.normal(0, 0.1, n)).astype(np.float32),
        "label": np.int8(1),
    })
    out = windowed_features(df, window_s=10, min_fill=0.0)
    df["w"] = assign_windows(df["ts_ms"].to_numpy(), 10)
    for _, row in out.iterrows():
        events = df[df["w"] == row["window_start"]][["X", "Y", "Z", "EDA", "HR", "TEMP"]].to_dict("records")
        ref = window_features(events)
        for name in FEATURE_NAMES:
            assert row[name] == pytest.approx(ref[name], rel=1e-9, abs=1e-9)
        assert row["label"] == 1 and row["label_purity"] == 1.0


def test_windows_align_to_epoch_like_flink():
    assert list(assign_windows(np.array([0, 29_999, 30_000, 61_000]), 30)) == [0, 0, 30_000, 60_000]


def test_partial_windows_are_dropped():
    df = pd.DataFrame({"id": "A", "ts_ms": np.arange(10) * 31, "X": 1.0, "Y": 1.0, "Z": 1.0,
                       "EDA": 0.1, "HR": 80.0, "TEMP": 33.0})
    assert windowed_features(df, 30).empty  # 10 samples << 50% of 960
