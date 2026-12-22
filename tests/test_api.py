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

    def latest_for_nurse(self, nurse_id, limit, site=None):
        self.queries.append(nurse_id)
        return [r for r in self.rows if r["id"] == nurse_id and site in (None, r.get("site"))][:limit]

    def nurse_ids(self, site=None):
        return sorted({r["id"] for r in self.rows if site in (None, r.get("site"))})

    def site_ids(self):
        return sorted({r["site"] for r in self.rows if "site" in r})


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


@pytest.fixture
def site_client():
    with TestClient(main.app) as c:
        c.app.state.influx = FakeInflux([
            {"id": "6D", "site": "ward-a", "time": 2, "stress_level": 2, "p_0": 0.1, "p_1": 0.2, "p_2": 0.7},
            {"id": "BG", "site": "ward-b", "time": 2, "stress_level": 0, "p_0": 0.8, "p_1": 0.1, "p_2": 0.1},
            {"id": "6D", "site": "ward-b", "time": 1, "stress_level": 1, "p_0": 0.2, "p_1": 0.7, "p_2": 0.1},
            {"id": "X1", "site": "unlisted", "time": 1, "stress_level": 0, "p_0": 0.9, "p_1": 0.05, "p_2": 0.05},
        ])
        c.app.state.sites = {"ward-a": {"display_name": "Ward A", "timezone": "Europe/London"},
                             "ward-c": {"display_name": "Ward C (not live yet)"}}
        yield c


def test_sites_merge_configured_and_seen(site_client):
    r = site_client.get("/sites")
    assert r.status_code == 200
    assert r.json() == [
        {"site": "unlisted", "display_name": None, "timezone": None, "configured": False, "nurses": 1},
        {"site": "ward-a", "display_name": "Ward A", "timezone": "Europe/London", "configured": True, "nurses": 1},
        {"site": "ward-b", "display_name": None, "timezone": None, "configured": False, "nurses": 2},
        {"site": "ward-c", "display_name": "Ward C (not live yet)", "timezone": None, "configured": True,
         "nurses": 0},
    ]


def test_nurse_ids_are_scoped_to_a_site(site_client):
    assert site_client.get("/sites/ward-b/nurses").json() == ["6D", "BG"]
    assert site_client.get("/sites/ward-a/nurses").json() == ["6D"]
    # Same nurse id at two sites: the site-scoped read returns only that site's windows.
    r = site_client.get("/sites/ward-b/nurses/6D/stress").json()
    assert r["site"] == "ward-b" and r["latest"]["stress_label"] == "moderate_stress"
    assert site_client.get("/sites/ward-a/nurses/6D/stress").json()["latest"]["stress_label"] == "high_stress"
    assert site_client.get("/sites/ward-a/nurses/BG/stress").status_code == 404


def test_site_ids_are_validated_before_reaching_influx(site_client):
    for bad in ["Ward-A", "a%27%20OR%201=1", "-x", "a" * 40]:
        assert site_client.get(f"/sites/{bad}/nurses").status_code == 422, bad


def test_influx_queries_quote_validated_site(monkeypatch):
    from api.app.influx import InfluxClient
    c = InfluxClient("http://influx.invalid", "db")
    seen = []
    monkeypatch.setattr(c, "query", lambda q: seen.append(q) or [])
    c.latest_for_nurse("6D", 5, "ward-a")
    c.nurse_ids("ward-a")
    c.nurse_ids()
    assert seen == [
        "SELECT * FROM stress_predictions WHERE \"id\" = '6D' AND \"site\" = 'ward-a' ORDER BY time DESC LIMIT 5",
        'SHOW TAG VALUES FROM stress_predictions WITH KEY = "id" WHERE "site" = \'ward-a\'',
        'SHOW TAG VALUES FROM stress_predictions WITH KEY = "id"',
    ]
    with pytest.raises(ValueError):
        c.nurse_ids("x' OR '1'='1")


def test_sites_file_in_the_repo_loads_and_bad_ids_fail(tmp_path):
    from api.app.sites import load_sites
    assert set(load_sites(os.path.join(ROOT, "config", "sites.json"))) == {"ward-a", "ward-b"}
    assert load_sites(str(tmp_path / "missing.json")) == {}
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"sites": {"Ward A": {}}}))
    with pytest.raises(ValueError):
        load_sites(str(bad))
