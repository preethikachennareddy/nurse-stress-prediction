"""
Stress prediction service.

    POST /v1/predict               score one window of features (called by Flink)
    GET  /nurses                   nurses with predictions in InfluxDB
    GET  /nurses/{id}/stress       latest stress scores for one nurse (any site)
    GET  /sites                    sites: configured in config/sites.json and/or seen in InfluxDB
    GET  /sites/{site}/nurses      nurses with predictions at one site
    GET  /sites/{site}/nurses/{id}/stress   latest stress scores for one nurse at one site
    GET  /v1/model                 model version, window size, CV metrics
    GET  /health                   liveness + model loaded
    GET  /metrics                  Prometheus metrics (latency, classes, drift)
"""
from __future__ import annotations

import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Dict, List, Optional

from fastapi import FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

from .drift import DriftMonitor
from .influx import NURSE_ID_RE, SITE_ID_RE, InfluxClient
from .sites import load_sites
from .model import STRESS_LABELS, FeatureError, StressModel

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("api")

MODEL_DIR = os.getenv("MODEL_DIR", os.path.join(os.path.dirname(__file__), "..", "..", "ml_model", "artifacts"))
INFLUX_URL = os.getenv("INFLUX_URL", "http://influxdb:8086")
INFLUX_DB = os.getenv("INFLUX_DB", "flink_sink")
SITES_CONFIG = os.getenv("SITES_CONFIG", os.path.join(os.path.dirname(__file__), "..", "..", "config", "sites.json"))
DRIFT_ENABLED = os.getenv("DRIFT_ENABLED", "true").lower() == "true"
DRIFT_INTERVAL_S = int(os.getenv("DRIFT_INTERVAL_S", "60"))
DRIFT_WINDOW_MIN = int(os.getenv("DRIFT_WINDOW_MIN", "30"))

PREDICTIONS = Counter("stress_predictions_total", "Predictions served", ["stress_class"])
REJECTED = Counter("stress_predictions_rejected_total", "Requests rejected", ["reason"])
LATENCY = Histogram("stress_predict_latency_seconds", "Model scoring latency",
                    buckets=(0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25))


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
async def lifespan(app: FastAPI):
    app.state.model = StressModel.load(MODEL_DIR)
    app.state.influx = InfluxClient(INFLUX_URL, INFLUX_DB)
    app.state.sites = load_sites(SITES_CONFIG)
    log.info("loaded model %s (window=%ss, %d features)", app.state.model.version,
             app.state.model.window_seconds, len(app.state.model.feature_names))
    if app.state.model.metadata.get("synthetic_data"):
        log.warning("SERVING A PLACEHOLDER MODEL TRAINED ON SYNTHETIC DATA. "
                    "Run `python -m stress_ml.train --data merged_data.csv` in ml_model/ and rebuild.")
    monitor = None
    if DRIFT_ENABLED and "reference" in app.state.model.metadata:
        monitor = DriftMonitor(app.state.influx, app.state.model.metadata["reference"],
                               DRIFT_INTERVAL_S, DRIFT_WINDOW_MIN)
        monitor.start()
    yield
    if monitor:
        monitor.stop()


app = FastAPI(title="Nurse Stress Prediction API", version="2.0.0", lifespan=lifespan)


@app.get("/health")
def health(request: Request):
    m: StressModel = request.app.state.model
    return {"status": "ok", "model_version": m.version}


@app.get("/v1/model")
def model_info(request: Request):
    md = request.app.state.model.metadata
    out = {k: md[k] for k in ("model_version", "model_type", "window_seconds", "feature_names",
                              "trained_at", "evaluation") if k in md}
    out["calibration"] = request.app.state.model.calibration.get("method", "none")
    # Alert rule chosen on held-out nurses at training time; Flink reads it at startup
    # (env vars ALERT_* override it). None for models trained before alerts existed.
    out["alerting"] = md.get("alerting")
    return out


@app.post("/v1/predict", response_model=PredictResponse)
def predict(req: PredictRequest, request: Request):
    m: StressModel = request.app.state.model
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
    level = max(probs, key=probs.get)
    PREDICTIONS.labels(stress_class=str(level)).inc()
    return PredictResponse(
        nurse_id=req.nurse_id,
        stress_level=level,
        stress_label=STRESS_LABELS[level],
        probabilities={STRESS_LABELS[k]: round(v, 6) for k, v in probs.items()},
        model_version=m.version,
    )


def _to_point(row: dict) -> StressPoint:
    level = int(row["stress_level"])
    return StressPoint(
        window_start_ms=int(row["time"]),
        stress_level=level,
        stress_label=STRESS_LABELS.get(level, "unknown"),
        probabilities={STRESS_LABELS[i]: row.get(f"p_{i}") for i in range(3) if row.get(f"p_{i}") is not None},
        n_events=row.get("n_events"),
        hr_mean=row.get("hr_mean"),
        eda_mean=row.get("eda_mean"),
        temp_mean=row.get("temp_mean"),
        end_to_end_latency_ms=row.get("e2e_latency_ms"),
    )


@app.get("/nurses", response_model=List[str])
def list_nurses(request: Request):
    try:
        return request.app.state.influx.nurse_ids()
    except Exception as exc:
        raise HTTPException(503, f"InfluxDB unavailable: {exc}") from exc


@app.get("/nurses/{nurse_id}/stress", response_model=NurseStress)
def nurse_stress(request: Request,
                 nurse_id: str = Path(..., pattern=NURSE_ID_RE.pattern),
                 limit: int = Query(10, ge=1, le=500)):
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
def list_sites(request: Request):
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
def list_site_nurses(request: Request, site: str = Path(..., pattern=SITE_ID_RE.pattern)):
    try:
        return request.app.state.influx.nurse_ids(site)
    except Exception as exc:
        raise HTTPException(503, f"InfluxDB unavailable: {exc}") from exc


@app.get("/sites/{site}/nurses/{nurse_id}/stress", response_model=NurseStress)
def site_nurse_stress(request: Request,
                      site: str = Path(..., pattern=SITE_ID_RE.pattern),
                      nurse_id: str = Path(..., pattern=NURSE_ID_RE.pattern),
                      limit: int = Query(10, ge=1, le=500)):
    return _nurse_stress(request, nurse_id, limit, site)


@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)
