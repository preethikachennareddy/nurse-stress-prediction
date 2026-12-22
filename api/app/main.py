"""
Stress prediction service.

    POST /v1/predict               score one window of features (called by Flink)
    GET  /nurses                   nurses with predictions in InfluxDB
    GET  /nurses/{id}/stress       latest stress scores for one nurse (any site)
    GET  /sites                    sites: configured in config/sites.json and/or seen in InfluxDB
    GET  /sites/{site}/nurses      nurses with predictions at one site
    GET  /sites/{site}/nurses/{id}/stress   latest stress scores for one nurse at one site
    POST /v1/explain               top SHAP contributions for one window of features, as sentences
    GET  /sites/{site}/nurses/{id}/explain   the same for a stored window (latest, or ?window_start_ms=)
    GET  /v1/model                 champion model version, window size, CV metrics
    GET  /v1/models                champion + challenger, live shadow comparison, reload events
    POST /v1/models/reload         check MODEL_STORE for new models now (also done every MODEL_RELOAD_S)
    GET  /health                   liveness + model loaded
    GET  /metrics                  Prometheus metrics (latency, classes, drift)

Every route but /health, /metrics and the docs needs an X-API-Key header when API_KEYS is
set (app/security.py); requests are rate-limited per key or client IP and get a request id
(app/obs.py) that is returned in X-Request-ID and written to every JSON log line.
"""
from __future__ import annotations

import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Awaitable, Callable, Dict, List, Mapping, Optional

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response
from fastapi.security import APIKeyHeader
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel, Field

from .drift import DriftMonitor
from .explain import explain
from .influx import NURSE_ID_RE, SITE_ID_RE, InfluxClient
from .model import STRESS_LABELS, FeatureError, StressModel
from .obs import REQUEST_ID_HEADER, new_request_id, request_id, setup_logging
from .registry import Loaded, ModelStore
from .security import HEADER as API_KEY_HEADER
from .security import Security
from .sites import load_sites

setup_logging()
log = logging.getLogger("api")
access_log = logging.getLogger("api.access")

MODEL_DIR = os.getenv("MODEL_DIR", os.path.join(os.path.dirname(__file__), "..", "..", "ml_model", "artifacts"))
INFLUX_URL = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_DB = os.getenv("INFLUX_DB", "flink_sink")
SITES_CONFIG = os.getenv("SITES_CONFIG", os.path.join(os.path.dirname(__file__), "..", "..", "config", "sites.json"))
MODEL_STORE = os.getenv("MODEL_STORE", os.path.join(os.path.dirname(__file__), "..", "..", "models"))
MODEL_RELOAD_S = float(os.getenv("MODEL_RELOAD_S", "5"))
DRIFT_ENABLED = os.getenv("DRIFT_ENABLED", "true").lower() == "true"
DRIFT_INTERVAL_S = int(os.getenv("DRIFT_INTERVAL_S", "60"))
DRIFT_WINDOW_MIN = int(os.getenv("DRIFT_WINDOW_MIN", "30"))

PREDICTIONS = Counter("stress_predictions_total", "Predictions served", ["stress_class"])
REJECTED = Counter("stress_predictions_rejected_total", "Requests rejected", ["reason"])
LATENCY = Histogram("stress_predict_latency_seconds", "Model scoring latency",
                    buckets=(0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25))
MODEL_INFO = Gauge("stress_model_info", "Model loaded per role (value 1)", ["role", "version", "source"])
RELOADS = Counter("stress_model_reloads_total", "Model reload attempts", ["role", "result"])
BY_ROLE = Counter("stress_predictions_by_role_total", "Predicted class per model role", ["role", "stress_class"])
SHADOW = Counter("stress_shadow_predictions_total", "Windows also scored by the challenger", ["agree"])
SHADOW_DIFF = Histogram("stress_shadow_p_high_abs_diff", "|P(high) champion - P(high) challenger|",
                        buckets=(0.01, 0.02, 0.05, 0.1, 0.2, 0.3, 0.5, 1.0))
EXPLANATIONS = Counter("stress_explanations_total", "Explanations served", ["kind"])
SHADOW_ERRORS = Counter("stress_shadow_errors_total", "Challenger failed to score a window")
REQUESTS = Counter("stress_api_requests_total", "HTTP requests by principal and status class",
                   ["principal", "status"])
DENIED = Counter("stress_api_denied_total", "Requests refused before reaching a route", ["reason"])

SECURITY = Security.from_env()


class PredictRequest(BaseModel):
    nurse_id: str = Field(..., pattern=NURSE_ID_RE.pattern)
    window_seconds: int = Field(..., gt=0)
    window_start_ms: Optional[int] = None
    features: Dict[str, float]


class PredictResponse(BaseModel):
    nurse_id: str
    stress_level: int
    stress_label: str
    probabilities: Dict[str, float]
    model_version: str


class StressPoint(BaseModel):
    window_start_ms: int
    stress_level: int
    stress_label: str
    probabilities: Dict[str, float]
    n_events: Optional[int] = None
    hr_mean: Optional[float] = None
    eda_mean: Optional[float] = None
    temp_mean: Optional[float] = None
    end_to_end_latency_ms: Optional[float] = None


class NurseStress(BaseModel):
    nurse_id: str
    site: Optional[str] = None
    latest: StressPoint
    history: List[StressPoint]


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    monitor: Optional[DriftMonitor] = None

    def on_change(role: str, old: Optional[Loaded], new: Optional[Loaded]) -> None:
        if old:
            try:
                MODEL_INFO.remove(role, old.model.version, old.source)
            except KeyError:
                pass
        if new:
            MODEL_INFO.labels(role, new.model.version, new.source).set(1)
            if role == "champion" and monitor is not None and "reference" in new.model.metadata:
                monitor.reference = new.model.metadata["reference"]  # drift against the served model

    store = ModelStore(MODEL_DIR, MODEL_STORE)
    for role in ("champion", "challenger"):
        loaded = getattr(store, role)
        if loaded:
            MODEL_INFO.labels(role, loaded.model.version, loaded.source).set(1)
    store.on_change = on_change
    store.on_event = lambda e: RELOADS.labels(e["role"], e["result"]).inc()
    app.state.store = store
    app.state.influx = InfluxClient(INFLUX_URL, INFLUX_DB)
    app.state.sites = load_sites(SITES_CONFIG)
    if not SECURITY.enabled:
        log.warning("API_KEYS is empty: authentication is OFF. Set API_KEYS for anything but local development.")
    else:
        log.info("API keys configured", extra={"key_names": [k.name for k in SECURITY.keys],
                                               "anonymous_read": SECURITY.anonymous_read})
    champion = store.champion.model
    log.info("loaded model %s from %s (window=%ss, %d features)", champion.version, store.champion.source,
             champion.window_seconds, len(champion.feature_names))
    if champion.metadata.get("synthetic_data"):
        log.warning("SERVING A PLACEHOLDER MODEL TRAINED ON SYNTHETIC DATA. "
                    "Run `python -m stress_ml.train --data merged_data.csv` in ml_model/ and rebuild.")
    if DRIFT_ENABLED and "reference" in champion.metadata:
        monitor = DriftMonitor(app.state.influx, champion.metadata["reference"],
                               DRIFT_INTERVAL_S, DRIFT_WINDOW_MIN)
        monitor.start()
    if MODEL_RELOAD_S > 0:
        store.start(MODEL_RELOAD_S)
    yield
    if monitor:
        monitor.stop()


# Declared for the OpenAPI "Authorize" button; the check itself is the middleware below.
_api_key_scheme = APIKeyHeader(name=API_KEY_HEADER, auto_error=False)
app = FastAPI(title="Nurse Stress Prediction API", version="2.0.0", lifespan=lifespan,
              dependencies=[Depends(_api_key_scheme)])


@app.middleware("http")
async def request_context(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
    rid = new_request_id(request.headers.get(REQUEST_ID_HEADER))
    token = request_id.set(rid)
    t0 = time.perf_counter()
    client = request.client.host if request.client else "unknown"
    try:
        d = SECURITY.decide(request.method, request.url.path, request.headers.get(API_KEY_HEADER), client)
        if not d.allowed:
            DENIED.labels("rate_limited" if d.status == 429 else "unauthorized").inc()
            headers = {REQUEST_ID_HEADER: rid}
            if d.status == 429:
                headers["Retry-After"] = str(max(1, int(d.retry_after_s + 0.999)))
            response: Response = JSONResponse({"detail": d.detail, "request_id": rid}, status_code=d.status, headers=headers)
        else:
            response = await call_next(request)
            response.headers[REQUEST_ID_HEADER] = rid
        if request.url.path != "/metrics":
            who = "anonymous" if d.principal.startswith("anon:") else d.principal  # bounded label set
            REQUESTS.labels(who, f"{response.status_code // 100}xx").inc()
            access_log.info("request", extra={
                "method": request.method, "path": request.url.path, "status": response.status_code,
                "duration_ms": round((time.perf_counter() - t0) * 1000, 2), "principal": d.principal})
        return response
    finally:
        request_id.reset(token)


@app.get("/health")
def health(request: Request) -> Dict[str, str]:
    m: StressModel = request.app.state.store.champion.model
    return {"status": "ok", "model_version": m.version}


@app.get("/v1/model")
def model_info(request: Request) -> Dict[str, Any]:
    m: StressModel = request.app.state.store.champion.model
    md = m.metadata
    out: Dict[str, Any] = {k: md[k] for k in ("model_version", "model_type", "window_seconds", "feature_names",
                              "trained_at", "evaluation") if k in md}
    out["calibration"] = m.calibration.get("method", "none")
    out["source"] = request.app.state.store.champion.source
    # Alert rule chosen on held-out nurses at training time; Flink reads it at startup
    # (env vars ALERT_* override it). None for models trained before alerts existed.
    out["alerting"] = md.get("alerting")
    return out


@app.post("/v1/predict", response_model=PredictResponse)
def predict(req: PredictRequest, request: Request) -> PredictResponse:
    store: ModelStore = request.app.state.store
    m: StressModel = store.champion.model       # read once: a reload mid-request can't mix models
    challenger = store.challenger
    if req.window_seconds != m.window_seconds:
        # Train/serve contract: the model only understands windows of the size it was trained on.
        REJECTED.labels(reason="window_mismatch").inc()
        raise HTTPException(422, f"model expects {m.window_seconds}s windows, got {req.window_seconds}s")
    start = time.perf_counter()
    try:
        probs = m.predict_proba(req.features)
    except FeatureError as exc:
        REJECTED.labels(reason="bad_features").inc()
        raise HTTPException(422, str(exc)) from exc
    LATENCY.observe(time.perf_counter() - start)
    level = max(probs, key=lambda k: probs[k])
    PREDICTIONS.labels(stress_class=str(level)).inc()
    BY_ROLE.labels("champion", str(level)).inc()
    if challenger is not None:
        _shadow(store, challenger, req.features, probs)
    return PredictResponse(
        nurse_id=req.nurse_id,
        stress_level=level,
        stress_label=STRESS_LABELS[level],
        probabilities={STRESS_LABELS[k]: round(v, 6) for k, v in probs.items()},
        model_version=m.version,
    )


def _shadow(store: ModelStore, challenger: Loaded, features: Mapping[str, float],
            champion_probs: Dict[int, float]) -> None:
    """Score with the challenger for comparison only; never changes the response."""
    try:
        cp = challenger.model.predict_proba(features)
    except Exception:
        SHADOW_ERRORS.inc()
        store.shadow.errors += 1
        return
    c_level = max(cp, key=lambda k: cp[k])
    BY_ROLE.labels("challenger", str(c_level)).inc()
    SHADOW.labels(agree=str(c_level == max(champion_probs, key=lambda k: champion_probs[k])).lower()).inc()
    SHADOW_DIFF.observe(abs(champion_probs[2] - cp[2]))
    store.shadow.add(champion_probs, cp)


@app.get("/v1/models")
def models(request: Request) -> Dict[str, Any]:
    out: Dict[str, Any] = request.app.state.store.describe()
    return out


@app.post("/v1/models/reload")
def reload_models(request: Request) -> Dict[str, Any]:
    changes = request.app.state.store.refresh()
    return {**request.app.state.store.describe(), "changes": changes}


def _to_point(row: Dict[str, Any]) -> StressPoint:
    level = int(row["stress_level"])
    return StressPoint(
        window_start_ms=int(row["time"]),
        stress_level=level,
        stress_label=STRESS_LABELS.get(level, "unknown"),
        probabilities={STRESS_LABELS[i]: float(row[f"p_{i}"]) for i in range(3) if row.get(f"p_{i}") is not None},
        n_events=row.get("n_events"),
        hr_mean=row.get("hr_mean"),
        eda_mean=row.get("eda_mean"),
        temp_mean=row.get("temp_mean"),
        end_to_end_latency_ms=row.get("e2e_latency_ms"),
    )


@app.get("/nurses", response_model=List[str])
def list_nurses(request: Request) -> List[str]:
    try:
        return [str(n) for n in request.app.state.influx.nurse_ids()]
    except Exception as exc:
        raise HTTPException(503, f"InfluxDB unavailable: {exc}") from exc


@app.get("/nurses/{nurse_id}/stress", response_model=NurseStress)
def nurse_stress(request: Request,
                 nurse_id: str = Path(..., pattern=NURSE_ID_RE.pattern),
                 limit: int = Query(10, ge=1, le=500)) -> NurseStress:
    return _nurse_stress(request, nurse_id, limit, None)


def _nurse_stress(request: Request, nurse_id: str, limit: int, site: Optional[str]) -> NurseStress:
    try:
        rows = request.app.state.influx.latest_for_nurse(nurse_id, limit, site)
    except Exception as exc:
        raise HTTPException(503, f"InfluxDB unavailable: {exc}") from exc
    if not rows:
        where = f" at site {site}" if site else ""
        raise HTTPException(404, f"no predictions for nurse {nurse_id}{where}")
    points = [_to_point(r) for r in rows]
    return NurseStress(nurse_id=nurse_id, site=site or rows[0].get("site"), latest=points[0], history=points)


class Site(BaseModel):
    site: str
    display_name: Optional[str] = None
    timezone: Optional[str] = None
    configured: bool
    nurses: int


@app.get("/sites", response_model=List[Site])
def list_sites(request: Request) -> List[Site]:
    configured = getattr(request.app.state, "sites", {})
    influx = request.app.state.influx
    try:
        seen = influx.site_ids()
        counts = {s: len(influx.nurse_ids(s)) for s in seen}
    except Exception as exc:
        raise HTTPException(503, f"InfluxDB unavailable: {exc}") from exc
    return [Site(site=s, display_name=configured.get(s, {}).get("display_name"),
                 timezone=configured.get(s, {}).get("timezone"), configured=s in configured,
                 nurses=counts.get(s, 0))
            for s in sorted(set(seen) | set(configured))]


@app.get("/sites/{site}/nurses", response_model=List[str])
def list_site_nurses(request: Request, site: str = Path(..., pattern=SITE_ID_RE.pattern)) -> List[str]:
    try:
        return [str(n) for n in request.app.state.influx.nurse_ids(site)]
    except Exception as exc:
        raise HTTPException(503, f"InfluxDB unavailable: {exc}") from exc


@app.get("/sites/{site}/nurses/{nurse_id}/stress", response_model=NurseStress)
def site_nurse_stress(request: Request,
                      site: str = Path(..., pattern=SITE_ID_RE.pattern),
                      nurse_id: str = Path(..., pattern=NURSE_ID_RE.pattern),
                      limit: int = Query(10, ge=1, le=500)) -> NurseStress:
    return _nurse_stress(request, nurse_id, limit, site)


LABEL_TO_CLASS = {v: k for k, v in STRESS_LABELS.items()}
TARGET = Query(None, pattern="^(" + "|".join(STRESS_LABELS.values()) + ")$",
               description="class to explain (default: the predicted class)")


def _explain(m: StressModel, features: Dict[str, float], top: int, target: Optional[str]) -> Dict[str, Any]:
    try:
        return explain(m, features, top, LABEL_TO_CLASS[target] if target else None)
    except FeatureError as exc:
        raise HTTPException(422, str(exc)) from exc


@app.post("/v1/explain")
def explain_window(req: PredictRequest, request: Request, top: int = Query(3, ge=1, le=16),
                   target: Optional[str] = TARGET) -> Dict[str, Any]:
    m: StressModel = request.app.state.store.champion.model
    if req.window_seconds != m.window_seconds:
        raise HTTPException(422, f"model expects {m.window_seconds}s windows, got {req.window_seconds}s")
    EXPLANATIONS.labels("features").inc()
    return {"nurse_id": req.nurse_id, **_explain(m, req.features, top, target)}


def _explain_stored(request: Request, nurse_id: str, site: Optional[str], window_start_ms: Optional[int],
                    top: int, target: Optional[str]) -> Dict[str, Any]:
    influx = request.app.state.influx
    try:
        rows = (influx.window_for_nurse(nurse_id, window_start_ms, site) if window_start_ms is not None
                else influx.latest_for_nurse(nurse_id, 1, site))
    except Exception as exc:
        raise HTTPException(503, f"InfluxDB unavailable: {exc}") from exc
    if not rows:
        raise HTTPException(404, f"no prediction for nurse {nurse_id}"
                                 + (f" at site {site}" if site else "")
                                 + (f" for window {window_start_ms}" if window_start_ms is not None else ""))
    row = rows[0]
    m: StressModel = request.app.state.store.champion.model
    features = {n: row.get(n) for n in m.feature_names}
    missing = [n for n, v in features.items() if v is None]
    if missing:
        raise HTTPException(409, f"stored window has no value for {missing}; it cannot be explained")
    EXPLANATIONS.labels("stored").inc()
    stored_version = row.get("model_version")
    level = int(row["stress_level"])
    return {
        "nurse_id": nurse_id, "site": site or row.get("site"), "window_start_ms": int(row["time"]),
        "stored_prediction": {"stress_label": STRESS_LABELS.get(level, "unknown"), "model_version": stored_version},
        "explained_with_the_model_that_scored_it": stored_version == m.version,
        **_explain(m, features, top, target),
    }


@app.get("/nurses/{nurse_id}/explain")
def nurse_explain(request: Request, nurse_id: str = Path(..., pattern=NURSE_ID_RE.pattern),
                  window_start_ms: Optional[int] = Query(None, ge=0), top: int = Query(3, ge=1, le=16),
                  target: Optional[str] = TARGET) -> Dict[str, Any]:
    return _explain_stored(request, nurse_id, None, window_start_ms, top, target)


@app.get("/sites/{site}/nurses/{nurse_id}/explain")
def site_nurse_explain(request: Request, site: str = Path(..., pattern=SITE_ID_RE.pattern),
                       nurse_id: str = Path(..., pattern=NURSE_ID_RE.pattern),
                       window_start_ms: Optional[int] = Query(None, ge=0), top: int = Query(3, ge=1, le=16),
                       target: Optional[str] = TARGET) -> Dict[str, Any]:
    return _explain_stored(request, nurse_id, site, window_start_ms, top, target)


@app.get("/metrics")
def metrics() -> PlainTextResponse:
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)
