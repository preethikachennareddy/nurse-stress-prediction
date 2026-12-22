"""
Promote a registered model version to serving, by alias.

    python scripts/promote_model.py --list
    python scripts/promote_model.py --alias challenger --version 3   # shadow-score it next to the champion
    python scripts/promote_model.py --alias champion --version 3     # serve it
    python scripts/promote_model.py --alias champion --version 2     # roll back
    python scripts/promote_model.py --unset challenger               # stop shadow scoring

Sets the alias in the MLflow registry (ml_model/stress_ml/tracking.py) and installs that
version's files into models/<alias>/. The API watches that directory (MODEL_RELOAD_S) and
swaps the model in without a restart. The install is atomic: files are written to a
temporary directory next to the target and renamed into place, so the API never sees a
half-written model. A model whose window size or features differ from the running one is
refused by the API (the Flink job would reject every response); that needs a restart.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
import time
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "ml_model"))

from stress_ml import tracking  # noqa: E402

MODELS_DIR = os.path.join(ROOT, "models")
REQUIRED = ("model.txt", "metadata.json")


def check_model_dir(path: str) -> dict:
    for name in REQUIRED:
        if not os.path.isfile(os.path.join(path, name)):
            raise ValueError(f"{path} has no {name}")
    with open(os.path.join(path, "metadata.json"), encoding="utf-8") as fh:
        md = json.load(fh)
    for key in ("model_version", "window_seconds", "feature_names"):
        if key not in md:
            raise ValueError(f"metadata.json has no {key}")
    return md


def install(src: str, alias: str, models_dir: str = MODELS_DIR, provenance: dict | None = None) -> str:
    """Copy a model directory to models_dir/alias atomically; returns the target path."""
    md = check_model_dir(src)
    os.makedirs(models_dir, exist_ok=True)
    target = os.path.join(models_dir, alias)
    tmp = tempfile.mkdtemp(prefix=f".tmp-{alias}-", dir=models_dir)
    for name in REQUIRED:
        shutil.copy2(os.path.join(src, name), os.path.join(tmp, name))
    with open(os.path.join(tmp, "REGISTRY.json"), "w", encoding="utf-8") as fh:
        json.dump({"alias": alias, "model_version": md["model_version"],
                   "installed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                   **(provenance or {})}, fh, indent=2)
    os.chmod(tmp, 0o755)
    old = None
    if os.path.exists(target):
        old = os.path.join(models_dir, f".old-{alias}-{time.time_ns()}")
        os.rename(target, old)
    os.rename(tmp, target)
    if old:
        shutil.rmtree(old, ignore_errors=True)
    return target


def uninstall(alias: str, models_dir: str = MODELS_DIR) -> bool:
    target = os.path.join(models_dir, alias)
    if not os.path.exists(target):
        return False
    old = os.path.join(models_dir, f".old-{alias}-{time.time_ns()}")
    os.rename(target, old)
    shutil.rmtree(old, ignore_errors=True)
    return True


def promote(alias: str, version: str, uri: str | None = None, models_dir: str = MODELS_DIR) -> dict:
    uri = uri or tracking.default_uri()
    with tempfile.TemporaryDirectory() as tmp:
        path = tracking.download_version(version, tmp, uri)
        md = check_model_dir(path)
        mv = tracking.set_alias(alias, version, uri)
        install(path, alias, models_dir, {"registered_model": tracking.REGISTERED_MODEL,
                                          "registry_version": str(version), "run_id": mv.run_id})
    return {"alias": alias, "registry_version": str(version), "model_version": md["model_version"]}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--alias", choices=tracking.ALIASES)
    ap.add_argument("--version", help="registered model version (see --list)")
    ap.add_argument("--unset", choices=tracking.ALIASES, help="remove an alias and its served copy")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--mlflow-uri", default=None, help="default: ml_model/mlflow.db or MLFLOW_TRACKING_URI")
    ap.add_argument("--models-dir", default=MODELS_DIR)
    a = ap.parse_args(argv)
    uri = a.mlflow_uri or tracking.default_uri()
    if a.list:
        for v in tracking.list_versions(uri):
            print(f"v{v['version']:<4} {v['model_version']:<40} window {v['window_seconds']}s  "
                  f"{','.join(v['aliases'])}")
        return 0
    if a.unset:
        tracking.delete_alias(a.unset, uri)
        removed = uninstall(a.unset, a.models_dir)
        print(f"{a.unset}: alias removed{', served copy removed' if removed else ''}")
        return 0
    if not (a.alias and a.version):
        ap.error("--alias and --version are required (or --list / --unset)")
    r = promote(a.alias, a.version, uri, a.models_dir)
    print(f"{r['alias']} -> registry v{r['registry_version']} ({r['model_version']}), "
          f"installed in {os.path.join(a.models_dir, r['alias'])}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
