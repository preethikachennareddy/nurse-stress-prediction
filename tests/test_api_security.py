"""API keys, rate limits, request ids and JSON logs."""
import json
import logging
import os

import pytest
from fastapi.testclient import TestClient

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("MODEL_DIR", os.path.join(ROOT, "ml_model", "artifacts"))
os.environ["DRIFT_ENABLED"] = "false"

from api.app import main  # noqa: E402
from api.app.obs import JsonFormatter, new_request_id, request_id  # noqa: E402
from api.app.security import RateLimiter, Security, parse_keys  # noqa: E402


def predict_body():
    meta = json.load(open(os.path.join(os.environ["MODEL_DIR"], "metadata.json")))
    return {"nurse_id": "6D", "window_seconds": meta["window_seconds"],
            "features": {f: 1.0 for f in meta["feature_names"]}}


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


@pytest.fixture
def secured(monkeypatch):
    clock = Clock()
    sec = Security(parse_keys("flink:fk:0,ops:ok:3", 600), anonymous_read=True, default_limit=2,
                   limiter=RateLimiter(clock=clock))
    monkeypatch.setattr(main, "SECURITY", sec)
    with TestClient(main.app) as c:
        yield c, clock


def test_parse_keys_validates_entries():
    keys = parse_keys(" flink:abc:0 , ops:def ", 600)
    assert [(k.name, k.limit_per_min) for k in keys] == [("flink", 0), ("ops", 600)]
    for bad in ("nokey", "a:", ":k", "a:k:-1", "a:k,a:j"):
        with pytest.raises(ValueError):
            parse_keys(bad, 600)


def test_writes_need_a_valid_key_and_reads_can_be_anonymous(secured):
    c, _ = secured
    assert c.post("/v1/predict", json=predict_body()).status_code == 401
    r = c.post("/v1/predict", json=predict_body(), headers={"X-API-Key": "wrong"})
    assert r.status_code == 401 and r.json()["detail"] == "invalid API key"
    assert c.post("/v1/predict", json=predict_body(), headers={"X-API-Key": "fk"}).status_code == 200
    assert c.get("/v1/model").status_code == 200          # anonymous read allowed
    assert c.get("/health").status_code == 200 and c.get("/metrics").status_code == 200
    assert c.get("/openapi.json").json()["components"]["securitySchemes"]["APIKeyHeader"]["name"] == "X-API-Key"


def test_reads_need_a_key_when_anonymous_read_is_off(monkeypatch):
    monkeypatch.setattr(main, "SECURITY", Security(parse_keys("ops:ok", 600), False, 600))
    with TestClient(main.app) as c:
        assert c.get("/v1/model").status_code == 401
        assert c.get("/v1/model", headers={"X-API-Key": "ok"}).status_code == 200
        assert c.get("/health").status_code == 200


def test_no_keys_means_auth_off(monkeypatch):
    monkeypatch.setattr(main, "SECURITY", Security([], False, 600))
    with TestClient(main.app) as c:
        assert c.post("/v1/predict", json=predict_body()).status_code == 200


def test_rate_limit_per_key_with_retry_after_and_unlimited_key(secured):
    c, clock = secured
    ops = {"X-API-Key": "ok"}  # 3 per minute
    assert [c.get("/v1/model", headers=ops).status_code for _ in range(4)] == [200, 200, 200, 429]
    r = c.get("/v1/model", headers=ops)
    assert r.status_code == 429 and r.headers["Retry-After"] == "20"
    clock.t += 20  # one token back (3 per minute)
    assert c.get("/v1/model", headers=ops).status_code == 200
    assert all(c.get("/v1/model", headers={"X-API-Key": "fk"}).status_code == 200 for _ in range(50))
    # anonymous clients share the default limit (2/min) per client IP, separately from keys
    assert [c.get("/v1/model").status_code for _ in range(3)] == [200, 200, 429]


def test_request_id_is_kept_or_generated_and_returned(secured):
    c, _ = secured
    r = c.get("/v1/model", headers={"X-Request-ID": "ward-a/6D/1700000000000"})
    assert r.headers["X-Request-ID"] == "ward-a/6D/1700000000000"
    generated = c.get("/v1/model", headers={"X-Request-ID": "bad id with spaces"}).headers["X-Request-ID"]
    assert len(generated) == 32 and " " not in generated
    denied = c.post("/v1/predict", json=predict_body())
    assert denied.headers["X-Request-ID"] == denied.json()["request_id"]
    assert new_request_id("x" * 129) != "x" * 129


def test_json_log_lines_carry_request_id_and_extra_fields():
    rec = logging.LogRecord("api.access", logging.INFO, __file__, 1, "request", None, None)
    rec.status = 200
    rec.principal = "flink"
    token = request_id.set("abc123")
    try:
        line = json.loads(JsonFormatter().format(rec))
    finally:
        request_id.reset(token)
    assert line["msg"] == "request" and line["request_id"] == "abc123"
    assert line["status"] == 200 and line["principal"] == "flink" and line["level"] == "INFO"


def test_access_log_never_contains_the_key(secured, caplog):
    c, _ = secured
    with caplog.at_level(logging.INFO, logger="api.access"):
        c.get("/v1/model", headers={"X-API-Key": "ok"})
    rec = [r for r in caplog.records if r.name == "api.access"][-1]
    assert rec.principal == "ops" and "ok" not in json.dumps({k: str(v) for k, v in vars(rec).items()
                                                               if k in ("principal", "path", "msg")})
