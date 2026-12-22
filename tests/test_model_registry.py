import json
import os
import shutil
import sys

import pytest
from fastapi.testclient import TestClient

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import promote_model  # noqa: E402

from api.app import main  # noqa: E402
from api.app.registry import ModelStore, fingerprint  # noqa: E402

IMAGE = os.path.join(ROOT, "ml_model", "artifacts")
CHALLENGER = os.path.join(ROOT, "tests", "fixtures", "models", "challenger")


def _version(path):
    return json.load(open(os.path.join(path, "metadata.json")))["model_version"]


def _broken_contract(tmp_path, window=60):
    d = tmp_path / f"wrong-window-{len(os.listdir(tmp_path))}"
    shutil.copytree(CHALLENGER, d)
    md = json.load(open(d / "metadata.json"))
    md["window_seconds"] = window
    md["model_version"] = f"SYNTHETIC-challenger-w{window}"
    json.dump(md, open(d / "metadata.json", "w"))
    return str(d)


def test_starts_on_the_image_model_without_a_store(tmp_path):
    s = ModelStore(IMAGE, str(tmp_path / "models"))
    assert s.champion.source == "image" and s.champion.model.version == _version(IMAGE)
    assert s.challenger is None and s.refresh() == []


def test_challenger_is_hot_loaded_replaced_and_removed(tmp_path):
    models = str(tmp_path / "models")
    s = ModelStore(IMAGE, models)
    promote_model.install(CHALLENGER, "challenger", models)
    [e] = s.refresh()
    assert (e["role"], e["result"], e["model_version"]) == ("challenger", "loaded", _version(CHALLENGER))
    assert s.challenger.model.version == "SYNTHETIC-challenger-w30"
    assert s.refresh() == []  # unchanged files: nothing to do
    assert promote_model.uninstall("challenger", models)
    [e] = s.refresh()
    assert e["result"] == "removed" and s.challenger is None


def test_a_model_that_breaks_the_serving_contract_is_refused_once(tmp_path):
    models = str(tmp_path / "models")
    s = ModelStore(IMAGE, models)
    promote_model.install(CHALLENGER, "challenger", models)
    s.refresh()
    promote_model.install(_broken_contract(tmp_path), "challenger", models)
    [e] = s.refresh()
    assert e["result"] == "rejected_contract" and "window_seconds: serving 30, new 60" in e["detail"]
    assert s.challenger.model.version == "SYNTHETIC-challenger-w30"  # the previous one keeps scoring
    assert s.refresh() == []  # refused once, not on every poll
    promote_model.install(_broken_contract(tmp_path, 60), "champion", models)
    [e] = s.refresh()
    assert e["role"] == "champion" and e["result"] == "rejected_contract"
    assert s.champion.source == "image"


def test_champion_promotion_and_fallback_to_the_image_model(tmp_path):
    models = str(tmp_path / "models")
    s = ModelStore(IMAGE, models)
    promote_model.install(CHALLENGER, "champion", models, {"registry_version": "2"})
    [e] = s.refresh()
    assert e["result"] == "loaded" and "was SYNTHETIC-placeholder-w30" in e["detail"]
    assert s.champion.source == "registry" and s.champion.registry["registry_version"] == "2"
    promote_model.uninstall("champion", models)
    [e] = s.refresh()
    assert e["result"] == "fallback_to_image" and s.champion.model.version == _version(IMAGE)


def test_install_is_atomic_and_leaves_no_temporary_directories(tmp_path):
    models = tmp_path / "models"
    promote_model.install(CHALLENGER, "challenger", str(models))
    first = fingerprint(str(models / "challenger"))
    promote_model.install(IMAGE, "challenger", str(models))
    assert fingerprint(str(models / "challenger")) != first
    assert sorted(os.listdir(models)) == ["challenger"]
    assert json.load(open(models / "challenger" / "REGISTRY.json"))["model_version"] == _version(IMAGE)
    with pytest.raises(ValueError, match="no model.txt"):
        promote_model.install(str(tmp_path), "challenger", str(models))


@pytest.fixture()
def shadow_client(tmp_path, monkeypatch):
    models = str(tmp_path / "models")
    promote_model.install(CHALLENGER, "challenger", models)
    monkeypatch.setattr(main, "MODEL_STORE", models)
    monkeypatch.setattr(main, "MODEL_RELOAD_S", 0)
    monkeypatch.setattr(main, "DRIFT_ENABLED", False)
    with TestClient(main.app) as c:
        yield c


def _body(i=0):
    md = json.load(open(os.path.join(IMAGE, "metadata.json")))
    feats = {n: 1.0 + 0.1 * i for n in md["feature_names"]}
    feats.update(hr_mean=80 + 5 * i, eda_mean=1 + i, temp_mean=33.0)
    return {"nurse_id": "6D", "window_seconds": md["window_seconds"], "features": feats}


def test_challenger_scores_in_shadow_and_never_answers(shadow_client):
    for i in range(4):
        r = shadow_client.post("/v1/predict", json=_body(i))
        assert r.status_code == 200 and r.json()["model_version"] == "SYNTHETIC-placeholder-w30"
    m = shadow_client.get("/v1/models").json()
    assert m["champion"]["source"] == "image" and m["challenger"]["model_version"] == "SYNTHETIC-challenger-w30"
    assert m["shadow"]["windows"] == 4 and 0 <= m["shadow"]["agreement"] <= 1
    assert sum(m["shadow"]["class_share"]["challenger"]) == pytest.approx(1, abs=1e-3)
    text = shadow_client.get("/metrics").text
    assert "stress_shadow_predictions_total" in text and "stress_shadow_p_high_abs_diff_bucket" in text
    assert 'stress_model_info{role="challenger",source="registry",version="SYNTHETIC-challenger-w30"} 1.0' in text


def test_reload_endpoint_applies_a_promotion_without_restart(shadow_client):
    models = main.MODEL_STORE
    promote_model.install(CHALLENGER, "champion", models)
    r = shadow_client.post("/v1/models/reload").json()
    assert [(e["role"], e["result"]) for e in r["changes"]] == [("champion", "loaded")]
    assert shadow_client.get("/v1/model").json()["model_version"] == "SYNTHETIC-challenger-w30"
    assert shadow_client.post("/v1/predict", json=_body()).json()["model_version"] == "SYNTHETIC-challenger-w30"
    assert 'stress_model_reloads_total{result="loaded",role="champion"}' in shadow_client.get("/metrics").text


def test_flatten_metrics_keeps_numeric_held_out_results():
    from stress_ml.tracking import flatten_metrics
    out = flatten_metrics({"models": {"lightgbm": {"macro_f1": 0.41, "per_nurse": [1, 2], "ok": True}},
                           "alerts": {"nested_held_out": {"episode_recall": 0.5, "x": float("nan")}},
                           "dataset": {"rows": 10}})
    assert out == {"models.lightgbm.macro_f1": 0.41, "alerts.nested_held_out.episode_recall": 0.5}


def test_register_promote_and_list_through_mlflow(tmp_path):
    pytest.importorskip("mlflow")
    from stress_ml import tracking
    uri = f"sqlite:///{tmp_path / 'mlflow.db'}"
    _, v1 = tracking.register_model_dir(IMAGE, uri, params={"seed": 42}, metrics={"models.lightgbm.macro_f1": 0.4})
    _, v2 = tracking.register_model_dir(CHALLENGER, uri)
    assert (v1, v2) == ("1", "2")
    models = str(tmp_path / "models")
    assert promote_model.main(["--mlflow-uri", uri, "--models-dir", models, "--alias", "challenger",
                               "--version", v2]) == 0
    reg = json.load(open(os.path.join(models, "challenger", "REGISTRY.json")))
    assert reg["registry_version"] == "2" and reg["model_version"] == "SYNTHETIC-challenger-w30"
    assert [v["aliases"] for v in tracking.list_versions(uri)] == [[], ["challenger"]]
    assert (tmp_path / "mlruns").is_dir()  # artifacts next to the SQLite store
    promote_model.main(["--mlflow-uri", uri, "--models-dir", models, "--unset", "challenger"])
    assert not os.path.exists(os.path.join(models, "challenger"))
    assert [v["aliases"] for v in tracking.list_versions(uri)] == [[], []]
