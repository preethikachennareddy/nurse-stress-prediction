import pytest

from api.app.drift import compute_drift, histogram_share, psi


def test_psi_is_zero_for_identical_distributions():
    assert psi([0.2, 0.3, 0.5], [0.2, 0.3, 0.5]) == pytest.approx(0.0, abs=1e-12)


def test_psi_grows_with_shift():
    small = psi([0.5, 0.5], [0.45, 0.55])
    large = psi([0.5, 0.5], [0.1, 0.9])
    assert 0 < small < 0.1 < 0.2 < large


def test_histogram_share_uses_open_ended_outer_bins():
    edges = [0, 10, 20, 30]
    assert histogram_share([-5, 5, 15, 25, 99], edges) == pytest.approx([0.4, 0.2, 0.4])


def test_compute_drift_on_prediction_rows():
    ref = {"class_share": [0.3, 0.3, 0.4],
           "features": {"hr_mean": {"edges": [50, 80, 110], "share": [0.5, 0.5]}}}
    rows = [{"stress_level": 2, "hr_mean": 100.0}] * 9 + [{"stress_level": 0, "hr_mean": 60.0}]
    out = compute_drift(ref, rows)
    assert out["prediction"] > 0.2      # mostly class 2 vs 40% expected
    assert out["hr_mean"] > 0.2         # 90% high HR vs 50% expected
    assert compute_drift(ref, []) == {}
