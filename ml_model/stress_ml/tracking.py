"""MLflow experiment tracking and model registry.

Training logs one MLflow run per call (parameters, held-out metrics, the report and the
exported model directory) and registers the model directory as a new version of the
registered model ``nurse-stress``. Promotion to serving is done by alias
(``champion`` / ``challenger``) with ``scripts/promote_model.py``, which copies that
version's files into ``models/<alias>/``; the API hot-reloads from there.

The model is registered as plain files (model.txt + metadata.json), the same contract
the API and the Flink job already use, not as an MLflow model flavor: serving does not
need MLflow installed.

Default store: SQLite at ml_model/mlflow.db, artifacts in ml_model/mlruns/ (both git-ignored).
Override with --mlflow-uri or MLFLOW_TRACKING_URI.
"""
from __future__ import annotations

import json
import math
import os
from typing import Dict, Optional, Tuple

os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")
os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
os.environ.setdefault("MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR", "false")

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REGISTERED_MODEL = "nurse-stress"
EXPERIMENT = "nurse-stress"
ALIASES = ("champion", "challenger")

# Sections of results.json worth tracking as metrics (all on held-out nurses).
METRIC_SECTIONS = ("models", "row_level", "window_ablation", "calibration", "alerts")


def default_uri(root: str = HERE) -> str:
    return os.environ.get("MLFLOW_TRACKING_URI") or f"sqlite:///{os.path.join(root, 'mlflow.db')}"


def _client(uri: str):
    import mlflow
    from mlflow import MlflowClient
    mlflow.set_tracking_uri(uri)
    return mlflow, MlflowClient(tracking_uri=uri)


def _artifact_root(uri: str) -> Optional[str]:
    # Keep artifacts next to a local SQLite store instead of in the current directory.
    if uri.startswith("sqlite:///"):
        return os.path.join(os.path.dirname(uri[len("sqlite:///"):]) or ".", "mlruns")
    return None


def flatten_metrics(results: dict) -> Dict[str, float]:
    """Numeric leaves of the held-out evaluation sections, named by their path."""
    out: Dict[str, float] = {}

    def walk(node, path):
        if isinstance(node, dict):
            for k, v in node.items():
                walk(v, f"{path}.{k}" if path else str(k))
        elif isinstance(node, (int, float)) and not isinstance(node, bool) and math.isfinite(node):
            name = "".join(c if c.isalnum() or c in "_-./ " else "_" for c in path)
            out[name[:250]] = float(node)

    for section in METRIC_SECTIONS:
        if section in results:
            walk(results[section], section)
    return out


def register_model_dir(model_dir: str, uri: Optional[str] = None, params: Optional[dict] = None,
                       metrics: Optional[Dict[str, float]] = None, report_dir: Optional[str] = None,
                       run_name: Optional[str] = None) -> Tuple[str, str]:
    """Log a run with the model directory as artifact `model` and register it.
    Returns (run_id, registered version)."""
    uri = uri or default_uri()
    mlflow, client = _client(uri)
    with open(os.path.join(model_dir, "metadata.json"), encoding="utf-8") as fh:
        md = json.load(fh)
    if mlflow.get_experiment_by_name(EXPERIMENT) is None:
        mlflow.create_experiment(EXPERIMENT, artifact_location=_artifact_root(uri))
    mlflow.set_experiment(EXPERIMENT)
    tags = {"model_version": md["model_version"], "window_seconds": str(md["window_seconds"]),
            "synthetic_data": str(bool(md.get("synthetic_data"))).lower(),
            "cv": str((md.get("evaluation") or {}).get("cv", ""))}
    with mlflow.start_run(run_name=run_name or md["model_version"]) as run:
        mlflow.set_tags(tags)
        if params:
            mlflow.log_params({k: str(v)[:500] for k, v in params.items()})
        if metrics:
            mlflow.log_metrics(metrics)
        mlflow.log_artifacts(model_dir, "model")
        if report_dir and os.path.isdir(report_dir):
            for name in ("model_report.md", "results.json"):
                path = os.path.join(report_dir, name)
                if os.path.exists(path):
                    mlflow.log_artifact(path, "report")
    try:
        client.get_registered_model(REGISTERED_MODEL)
    except Exception:  # not registered yet
        client.create_registered_model(
            REGISTERED_MODEL, description="Nurse stress classifier (LightGBM on 30 s wearable windows). "
                                          "Files: model.txt + metadata.json, the serving contract.")
    mv = client.create_model_version(REGISTERED_MODEL, f"{run.info.artifact_uri}/model", run.info.run_id,
                                     tags=tags)
    return run.info.run_id, str(mv.version)


def log_training_run(results: dict, args: dict, model_dir: str, report_dir: str,
                     uri: Optional[str] = None) -> Tuple[str, str]:
    return register_model_dir(model_dir, uri, params=args, metrics=flatten_metrics(results),
                              report_dir=report_dir)


def set_alias(alias: str, version: str, uri: Optional[str] = None):
    """Point an alias at a version; returns the model version entity."""
    if alias not in ALIASES:
        raise ValueError(f"alias must be one of {ALIASES}")
    _, client = _client(uri or default_uri())
    client.set_registered_model_alias(REGISTERED_MODEL, alias, str(version))
    return client.get_model_version(REGISTERED_MODEL, str(version))


def delete_alias(alias: str, uri: Optional[str] = None) -> None:
    _, client = _client(uri or default_uri())
    try:
        client.delete_registered_model_alias(REGISTERED_MODEL, alias)
    except Exception:  # alias not set
        pass


def download_version(version: str, dst: str, uri: Optional[str] = None) -> str:
    mlflow, client = _client(uri or default_uri())
    mv = client.get_model_version(REGISTERED_MODEL, str(version))
    return mlflow.artifacts.download_artifacts(artifact_uri=mv.source, dst_path=dst)


def list_versions(uri: Optional[str] = None) -> list:
    _, client = _client(uri or default_uri())
    try:
        rm = client.get_registered_model(REGISTERED_MODEL)
    except Exception:
        return []
    aliases: Dict[str, list] = {}
    for alias, v in (rm.aliases or {}).items():
        aliases.setdefault(str(v), []).append(alias)
    out = []
    for mv in client.search_model_versions(f"name='{REGISTERED_MODEL}'"):
        out.append({"version": str(mv.version), "model_version": mv.tags.get("model_version"),
                    "window_seconds": mv.tags.get("window_seconds"), "run_id": mv.run_id,
                    "aliases": sorted(aliases.get(str(mv.version), []))})
    return sorted(out, key=lambda d: int(d["version"]))
