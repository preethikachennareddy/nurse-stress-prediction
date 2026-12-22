"""/explain: SHAP contributions that add up, in the right order, in sentences that say what they mean."""
import json
import os

import numpy as np
import pytest
from fastapi.testclient import TestClient

from api.app import main
from api.app.explain import describe_feature, explain, percentile_band
from api.app.model import StressModel

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MODEL = StressModel.load(os.path.join(ROOT, "ml_model", "artifacts"))


def window(**over):
    f = {n: 1.0 for n in MODEL.feature_names}
    f.update(hr_mean=95.0, hr_std=6.0, eda_mean=3.2, eda_std=0.4, temp_mean=33.1, acc_mean=1.0)
    f.update(over)
    return f


@pytest.mark.parametrize("target", [None, 0, 1, 2])
def test_contributions_add_up_to_the_raw_score(target):
    e = explain(MODEL, window(), top=16, target_class=target)
    raw = MODEL.booster.predict(MODEL.vectorize(window()), raw_score=True)[0]
    cls = {"no_stress": 0, "moderate_stress": 1, "high_stress": 2}[e["explained_class"]]
    assert cls == (target if target is not None else int(np.argmax(raw)))
    total = e["base_value"] + sum(r["contribution"] for r in e["reasons"])
    assert total == pytest.approx(raw[cls], abs=1e-3)  # rounded to 4 decimals per reason
    assert e["raw_score"] == pytest.approx(raw[cls], abs=1e-4)


def test_top_reasons_are_the_largest_contributions_in_order():
    full = explain(MODEL, window(), top=16)["reasons"]
    top3 = explain(MODEL, window(), top=3)["reasons"]
    assert [r["feature"] for r in top3] == [r["feature"] for r in full[:3]]
    mags = [abs(r["contribution"]) for r in full]
    assert mags == sorted(mags, reverse=True)


def test_sentences_match_the_sign_and_never_claim_an_effect_of_zero():
    for r in explain(MODEL, window(), top=16)["reasons"]:
        if r["contribution"] > 0:
            assert r["direction"] == "up" and "pushed the score toward" in r["text"]
        elif r["contribution"] < 0:
            assert r["direction"] == "down" and "pushed the score away from" in r["text"]
        else:
            assert r["direction"] == "none" and "did not use it" in r["text"]


def test_feature_names_and_training_percentiles_read_naturally():
    assert describe_feature("hr_mean") == "average heart rate"
    assert describe_feature("eda_std") == "variability of skin conductance (EDA)"
    ref = MODEL.metadata["reference"]
    edges = ref["features"]["hr_mean"]["edges"]
    assert percentile_band(ref, "hr_mean", edges[0] - 1) == "lower than 90% of training windows"
    assert percentile_band(ref, "hr_mean", edges[-1] + 1) == "higher than 90% of training windows"
    mid = (edges[5] + edges[6]) / 2
    assert percentile_band(ref, "hr_mean", mid) == "between the 50th and 60th percentile of training windows"
    assert percentile_band(ref, "hr_std", 3.0) is None  # no stored reference for this feature
    text = explain(MODEL, window(), top=16)["reasons"]
    assert any(r["text"].startswith("Average skin conductance (EDA) was 3.20 µS") for r in text)


class FakeInflux:
    def __init__(self, rows):
        self.rows = rows

    def latest_for_nurse(self, nurse_id, limit, site=None):
        rows = [r for r in self.rows if r["id"] == nurse_id and site in (None, r["site"])]
        return sorted(rows, key=lambda r: -r["time"])[:limit]

    def window_for_nurse(self, nurse_id, t, site=None):
        return [r for r in self.latest_for_nurse(nurse_id, 100, site) if r["time"] == t]


def stored(t, **over):
    return {"id": "6D", "site": "ward-a", "time": t, "stress_level": 2, "model_version": MODEL.version,
            **window(**over)}


@pytest.fixture()
def client(monkeypatch):
    monkeypatch.setattr(main, "MODEL_RELOAD_S", 0)
    monkeypatch.setattr(main, "DRIFT_ENABLED", False)
    with TestClient(main.app) as c:
        c.app.state.influx = FakeInflux([stored(1_000), stored(31_000, hr_mean=120.0),
                                         {"id": "BG", "site": "ward-b", "time": 1_000, "stress_level": 0,
                                          "model_version": "old", "hr_mean": 80.0}])
        yield c


def test_explain_features_endpoint(client):
    body = {"nurse_id": "6D", "window_seconds": MODEL.window_seconds, "features": window()}
    r = client.post("/v1/explain", json=body)
    assert r.status_code == 200
    e = r.json()
    assert len(e["reasons"]) == 3 and e["model_version"] == MODEL.version and "not a clinical finding" in e["note"]
    r = client.post("/v1/explain?target=high_stress&top=5", json=body).json()
    assert r["explained_class"] == "high_stress" and len(r["reasons"]) == 5
    assert client.post("/v1/explain?target=panic", json=body).status_code == 422
    assert client.post("/v1/explain", json={**body, "window_seconds": 60}).status_code == 422
    bad = {**body, "features": {k: v for k, v in window().items() if k != "hr_mean"}}
    assert client.post("/v1/explain", json=bad).status_code == 422


def test_explain_a_stored_window_latest_or_by_time(client):
    latest = client.get("/sites/ward-a/nurses/6D/explain").json()
    assert latest["window_start_ms"] == 31_000 and latest["stored_prediction"]["stress_label"] == "high_stress"
    assert latest["explained_with_the_model_that_scored_it"] is True
    hr = next((r for r in explain(MODEL, window(hr_mean=120.0), top=16)["reasons"] if r["feature"] == "hr_mean"))
    full = client.get("/sites/ward-a/nurses/6D/explain?top=16").json()
    assert next(r for r in full["reasons"] if r["feature"] == "hr_mean") == hr
    older = client.get("/nurses/6D/explain?window_start_ms=1000").json()
    assert older["window_start_ms"] == 1_000 and older["site"] == "ward-a"
    assert client.get("/sites/ward-b/nurses/6D/explain").status_code == 404
    assert client.get("/nurses/6D/explain?window_start_ms=5").status_code == 404
    r = client.get("/sites/ward-b/nurses/BG/explain")
    assert r.status_code == 409 and "cannot be explained" in r.json()["detail"]
    assert client.get("/sites/Ward%20A/nurses/6D/explain").status_code == 422
    assert 'stress_explanations_total{kind="stored"}' in client.get("/metrics").text
