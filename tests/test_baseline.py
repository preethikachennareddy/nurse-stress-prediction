"""Personalised baselines (stress_ml/baseline.py): no look-ahead, warm-up, and the decision rule."""
import numpy as np
import pandas as pd
import pytest

from stress_ml import baseline as bl
from stress_ml.features import FEATURE_NAMES, SAMPLE_RATE_HZ

W = 30
FULL = W * SAMPLE_RATE_HZ


def _windows(n_nurses=3, n=40, seed=0, sparse_every=0):
    rng = np.random.default_rng(seed)
    rows = []
    for k in range(n_nurses):
        for i in range(n):
            n_events = FULL // 4 if sparse_every and i % sparse_every == 0 else FULL
            rows.append({"id": f"N{k}", "window_start": 1_000_000 + i * W * 1000, "n_events": n_events,
                         **{f: rng.normal(10 * k, 1 + k) for f in FEATURE_NAMES}})
    return pd.DataFrame(rows)


def test_zscores_use_only_earlier_full_windows():
    w = _windows(sparse_every=5)
    warm = 3
    out = bl.add_relative_features(w, W, warmup_minutes=warm * W / 60)
    for _nurse, g in out.groupby("id"):
        g = g.sort_values("window_start")
        x = g[list(FEATURE_NAMES)].to_numpy()
        full = g["n_events"].to_numpy() >= bl.MIN_FILL * FULL
        z = g[list(bl.Z_NAMES)].to_numpy()
        ready = g[bl.READY].to_numpy()
        for i in range(len(g)):
            prev = x[:i][full[:i]]
            if len(prev) < warm:
                assert ready[i] == 0 and np.all(z[i] == 0)
            else:
                expect = np.clip((x[i] - prev.mean(0)) / prev.std(0), -bl.Z_CLIP, bl.Z_CLIP)
                assert ready[i] == 1
                np.testing.assert_allclose(z[i], expect, rtol=1e-9, atol=1e-9)


def test_later_windows_never_change_earlier_scores():
    w = _windows()
    a = bl.add_relative_features(w, W, warmup_minutes=1)
    w2 = w.copy()
    late = w2["window_start"] >= w2["window_start"].median()
    w2.loc[late, list(FEATURE_NAMES)] *= 100  # wildly different future
    b = bl.add_relative_features(w2, W, warmup_minutes=1)
    early = a["window_start"] < w["window_start"].median()
    pd.testing.assert_frame_equal(a.loc[early, list(bl.RELATIVE_FEATURES)],
                                  b.loc[early, list(bl.RELATIVE_FEATURES)])


def test_input_order_does_not_matter_and_nurses_are_independent():
    w = _windows()
    a = bl.add_relative_features(w, W, 2)
    b = bl.add_relative_features(w.sample(frac=1, random_state=3), W, 2)
    pd.testing.assert_frame_equal(a, b)
    only_n1 = bl.add_relative_features(w[w["id"] == "N1"], W, 2)
    pd.testing.assert_frame_equal(only_n1.reset_index(drop=True),
                                  a[a["id"] == "N1"].reset_index(drop=True))


def test_warmup_window_count_and_clip():
    assert bl.warmup_windows(30, 30) == 60 and bl.warmup_windows(10, 60) == 10 and bl.warmup_windows(1, 45) == 2
    b = bl.RunningBaseline(2)
    for v in ([1.0, 5.0], [1.0, 5.0], [1.0, 5.0]):  # zero variance -> std floor, then clip
        b.update(np.array(v))
    z, ready = b.zscores(np.array([2.0, 5.0]), min_windows=3)
    assert ready == 1 and z[0] == bl.Z_CLIP and z[1] == 0


def _offset_dominated(n_nurses=8, n=240, seed=1):
    """Stress raises every feature by 1 sd *relative to the nurse*, but nurses differ by
    up to 20 sd: absolute values say little about unseen nurses, z-scores say a lot."""
    rng = np.random.default_rng(seed)
    rows = []
    for k in range(n_nurses):
        offset = rng.uniform(-20, 20, len(FEATURE_NAMES))
        labels = np.repeat(rng.integers(0, 3, n // 20), 20)
        for i, y in enumerate(labels):
            rows.append({"id": f"N{k}", "window_start": i * W * 1000, "n_events": FULL, "label": int(y),
                         "label_purity": 1.0,
                         **dict(zip(FEATURE_NAMES, offset + 1.0 * y + rng.normal(0, 0.5, len(FEATURE_NAMES)), strict=True))})
    return pd.DataFrame(rows)


def _lgbm():
    from lightgbm import LGBMClassifier
    return LGBMClassifier(n_estimators=60, num_leaves=7, min_child_samples=10, verbose=-1, random_state=0)


def test_experiment_detects_a_real_baseline_effect():
    r = bl.run_experiment(_offset_dominated(), W, _lgbm, warmups=[5], folds=4, log=lambda m: None)
    pre = r["by_warmup_minutes"][str(bl.PREREGISTERED_WARMUP_MIN)]
    assert set(r["by_warmup_minutes"]) == {"5", str(bl.PREREGISTERED_WARMUP_MIN)}
    assert pre["relative"]["macro_f1"] > pre["absolute"]["macro_f1"] + 0.1
    assert r["decision"]["adopt"] is True
    assert pre["share_scored_with_baseline"] == pytest.approx(1 - 60 / 240)
    text = "\n".join(bl.report_lines(r))
    assert "**Decision: adopt.**" in text and "(pre-registered)" in text


def _fake(abs_f1, rel_f1, both_f1, improved, nurses=10):
    m = lambda f: {"macro_f1": f}  # noqa: E731
    p = {"nurses_improved": improved, "nurses": nurses}
    return {str(bl.PREREGISTERED_WARMUP_MIN): {
        "absolute": m(abs_f1), "relative": m(rel_f1), "absolute+relative": m(both_f1),
        "paired_vs_absolute": {"relative": p, "absolute+relative": p}}}


@pytest.mark.parametrize("abs_f1,rel_f1,both_f1,improved,adopt", [
    (0.40, 0.42, 0.41, 6, True),    # enough gain, most nurses better
    (0.40, 0.405, 0.40, 9, False),  # gain below MIN_GAIN
    (0.40, 0.45, 0.41, 5, False),   # pooled gain carried by a minority of nurses (5/10 is not > half)
    (0.40, 0.30, 0.30, 0, False),   # worse
])
def test_decision_rule(abs_f1, rel_f1, both_f1, improved, adopt):
    d = bl.decide(_fake(abs_f1, rel_f1, both_f1, improved))
    assert d["adopt"] is adopt
    assert d["best_feature_set"] == ("relative" if rel_f1 >= both_f1 else "absolute+relative")
