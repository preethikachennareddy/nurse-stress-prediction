"""API tests with the real exported model and a fake InfluxDB."""
import json
import os

import pytest
from fastapi.testclient import TestClient

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("MODEL_DIR", os.path.join(ROOT, "ml_model", "artifacts"))
os.environ["DRIFT_ENABLED"] = "false"

from api.app import main  # noqa: E402


class FakeInflux:
    def __init__(self, rows):
        self.rows = rows
        self.queries = []

    def latest_for_nurse(self, nurse_id, limit):
        self.queries.append(nurse_id)
        return [r for r in self.rows if r["id"] == nurse_id][:limit]

    def nurse_ids(self):
        return sorted({r["id"] for r in self.rows})


@pytest.fixture
def client():
    with TestClient(main.app) as c:
        c.app.state.influx = FakeInflux([
            {"id": "6D", "time": 1_700_000_030_000, "stress_level": 2, "p_0": 0.1, "p_1": 0.2, "p_2": 0.7,
             "n_events": 960, "hr_mean": 101.2, "eda_mean": 2.1, "temp_mean": 32.0, "e2e_latency_ms": 840},
            {"id": "6D", "time": 1_700_000_000_000, "stress_level": 0, "p_0": 0.8, "p_1": 0.1, "p_2": 0.1,
             "n_events": 960},
        ])
        yield c


@pytest.fixture
def metadata():
    return json.load(open(os.path.join(os.environ["MODEL_DIR"], "metadata.json")))


def body(md, **over):
    b = {"nurse_id": "6D", "window_seconds": md["window_seconds"],
         "features": {f: 1.0 for f in md["feature_names"]}}
    b["features"].update({"hr_mean": 95.0, "temp_mean": 32.5, "acc_mean": 64.0})
    b.update(over)
    return b


def test_health(client, metadata):
    r = client.get("/health")
    assert r.status_code == 200 and r.json()["model_version"] == metadata["model_version"]


def test_predict_returns_class_and_probabilities(client, metadata):
    r = client.post("/v1/predict", json=body(metadata))
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["stress_level"] in (0, 1, 2)
    assert set(out["probabilities"]) == {"no_stress", "moderate_stress", "high_stress"}
    assert sum(out["probabilities"].values()) == pytest.approx(1.0, abs=1e-4)


def test_window_size_contract_is_enforced(client, metadata):
    r = client.post("/v1/predict", json=body(metadata, window_seconds=metadata["window_seconds"] + 1))
    assert r.status_code == 422 and "expects" in r.json()["detail"]


def test_missing_feature_is_rejected(client, metadata):
    b = body(metadata)
    del b["features"]["eda_std"]
    assert client.post("/v1/predict", json=b).status_code == 422


def test_latest_stress_for_nurse(client):
    r = client.get("/nurses/6D/stress?limit=5")
    assert r.status_code == 200
    out = r.json()
    assert out["latest"]["stress_level"] == 2 and out["latest"]["stress_label"] == "high_stress"
    assert out["latest"]["probabilities"]["high_stress"] == 0.7
    assert len(out["history"]) == 2


def test_unknown_nurse_is_404(client):
    assert client.get("/nurses/ZZ/stress").status_code == 404


def test_nurse_id_injection_is_rejected_before_query(client):
    r = client.get("/nurses/6D'%20OR%201=1/stress")
    assert r.status_code == 422
    assert client.app.state.influx.queries == []


def test_list_nurses(client):
    assert client.get("/nurses").json() == ["6D"]


def test_metrics_exposed(client, metadata):
    client.post("/v1/predict", json=body(metadata))
    text = client.get("/metrics").text
    assert "stress_predictions_total" in text and "stress_predict_latency_seconds" in text
