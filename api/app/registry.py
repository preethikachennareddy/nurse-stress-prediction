"""Champion / challenger models with hot reload.

The champion answers every request. A challenger, if one is installed, scores the same
windows in shadow: its answer is never returned, only compared with the champion's
(agreement, |ΔP(high)|, class shares), so a new model can be judged on live traffic
before it is promoted. There are no labels online; the held-out-nurse metrics of each
version are in its metadata (and in MLflow).

Models are read from MODEL_STORE/<role>/ (installed there by scripts/promote_model.py)
and, for the champion, fall back to the model baked into the image (MODEL_DIR). A
background thread checks every MODEL_RELOAD_S seconds whether the files changed and
swaps the model in. The serving contract (window size, feature names and order,
classes) is fixed when the process starts, because the Flink job read it then: a model
that breaks it is refused and the current one keeps serving.
"""
from __future__ import annotations

import hashlib
import logging
import os
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Deque, Dict, List, Optional

from .model import StressModel

Json = Dict[str, Any]

log = logging.getLogger("api.registry")

ROLES = ("champion", "challenger")
HIGH = 2


def fingerprint(model_dir: str) -> Optional[str]:
    """Content hash of a model directory, or None if it has no complete model."""
    h = hashlib.sha256()
    for name in ("model.txt", "metadata.json"):
        path = os.path.join(model_dir, name)
        if not os.path.isfile(path):
            return None
        with open(path, "rb") as fh:
            h.update(fh.read())
    return h.hexdigest()[:16]


def contract(m: StressModel) -> Json:
    return {"window_seconds": m.window_seconds, "feature_names": list(m.feature_names),
            "classes": m.metadata.get("classes")}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class Loaded:
    model: StressModel
    source: str          # "registry" (MODEL_STORE) or "image" (MODEL_DIR)
    path: str
    fingerprint: str
    loaded_at: str = field(default_factory=_now)
    registry: Optional[Json] = None

    def describe(self) -> Json:
        md = self.model.metadata
        return {"model_version": self.model.version, "source": self.source, "loaded_at": self.loaded_at,
                "fingerprint": self.fingerprint, "registry": self.registry,
                "window_seconds": self.model.window_seconds, "synthetic_data": bool(md.get("synthetic_data")),
                "evaluation": md.get("evaluation"), "alerting": md.get("alerting")}


class ShadowStats:
    """Live champion-vs-challenger comparison since the current pair was loaded."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.reset()

    def reset(self) -> None:
        self.n = 0
        self.agree = 0
        self.abs_diff_sum = 0.0
        self.classes = {r: [0, 0, 0] for r in ROLES}
        self.errors = 0

    def add(self, champion: Dict[int, float], challenger: Dict[int, float]) -> None:
        c = max(champion, key=lambda i: champion[i])
        k = max(challenger, key=lambda i: challenger[i])
        with self.lock:
            self.n += 1
            self.agree += int(c == k)
            self.abs_diff_sum += abs(champion[HIGH] - challenger[HIGH])
            self.classes["champion"][c] += 1
            self.classes["challenger"][k] += 1

    def describe(self) -> Json:
        with self.lock:
            n = self.n
            return {"windows": n, "errors": self.errors,
                    "agreement": round(self.agree / n, 4) if n else None,
                    "mean_abs_diff_p_high": round(self.abs_diff_sum / n, 4) if n else None,
                    "class_share": {r: [round(x / n, 4) for x in v] if n else None
                                    for r, v in self.classes.items()}}


class ModelStore:
    def __init__(self, image_dir: str, store_dir: Optional[str],
                 on_change: Optional[Callable[[str, Optional[Loaded], Optional[Loaded]], None]] = None,
                 on_event: Optional[Callable[[Json], None]] = None):
        self.image_dir = image_dir
        self.store_dir = store_dir
        self.on_change = on_change
        self.on_event = on_event
        self.lock = threading.Lock()
        self.events: Deque[Json] = deque(maxlen=20)
        self.shadow = ShadowStats()
        self.champion: Loaded = self._load_champion_initial()
        self.contract = contract(self.champion.model)
        self.challenger: Optional[Loaded] = None
        self._rejected: Dict[str, str] = {}   # role -> fingerprint refused, to log once
        self.refresh()

    # ------------------------------------------------------------------ loading
    def _role_dir(self, role: str) -> Optional[str]:
        return os.path.join(self.store_dir, role) if self.store_dir else None

    def _read(self, path: str, source: str) -> Loaded:
        fp = fingerprint(path)
        if fp is None:
            raise FileNotFoundError(f"no complete model in {path}")
        registry = None
        reg_path = os.path.join(path, "REGISTRY.json")
        if os.path.exists(reg_path):
            import json
            with open(reg_path, encoding="utf-8") as fh:
                registry = json.load(fh)
        return Loaded(StressModel.load(path), source, path, fp, registry=registry)

    def _load_champion_initial(self) -> Loaded:
        d = self._role_dir("champion")
        if d and fingerprint(d):
            try:
                return self._read(d, "registry")
            except Exception as exc:  # fall back to the image model rather than not starting
                log.error("champion in %s does not load (%s); serving the image model", d, exc)
        return self._read(self.image_dir, "image")

    def _event(self, role: str, result: str, version: Optional[str], detail: str = "") -> Json:
        e: Json = {"at": _now(), "role": role, "result": result, "model_version": version, "detail": detail}
        self.events.appendleft(e)
        if self.on_event:
            try:
                self.on_event(e)
            except Exception:
                log.exception("on_event failed")
        (log.warning if result in ("rejected_contract", "failed") else log.info)(
            "model %s %s: %s %s", role, result, version, detail)
        return e

    def _check_contract(self, m: StressModel) -> Optional[str]:
        got = contract(m)
        diffs = [k for k in self.contract if got[k] != self.contract[k]]
        if not diffs:
            return None
        return "; ".join(f"{k}: serving {self.contract[k]!r}, new {got[k]!r}" for k in diffs)

    def refresh(self) -> List[Json]:
        """Load any model whose files changed. Returns the events this call produced."""
        out: List[Json] = []
        with self.lock:
            for role in ROLES:
                out.extend(self._refresh_role(role))
        return out

    def _refresh_role(self, role: str) -> List[Json]:
        current: Optional[Loaded] = getattr(self, role)
        d = self._role_dir(role)
        fp = fingerprint(d) if d else None
        if d is None or fp is None:
            if role == "champion" and current is not None and current.source == "registry":
                # Served copy removed: go back to the model in the image.
                return self._swap(role, self._read(self.image_dir, "image"), "fallback_to_image")
            if role == "challenger" and current is not None:
                self.challenger = None
                self.shadow.reset()
                self._notify(role, current, None)
                return [self._event(role, "removed", current.model.version)]
            return []
        if current is not None and current.fingerprint == fp and current.source == "registry":
            return []
        if self._rejected.get(role) == fp:
            return []
        try:
            new = self._read(d, "registry")
        except Exception as exc:
            self._rejected[role] = fp
            return [self._event(role, "failed", None, str(exc)[:300])]
        why = self._check_contract(new.model)
        if why:
            self._rejected[role] = fp
            return [self._event(role, "rejected_contract", new.model.version,
                                why + ". Restart the Flink job and the API to change the contract.")]
        return self._swap(role, new, "loaded")

    def _swap(self, role: str, new: Loaded, result: str) -> List[Json]:
        old = getattr(self, role)
        setattr(self, role, new)  # one reference assignment: requests see the old or the new model
        self._rejected.pop(role, None)
        self.shadow.reset()
        self._notify(role, old, new)
        detail = f"was {old.model.version}" if old else ""
        if role == "champion" and old and old.model.metadata.get("alerting") != new.model.metadata.get("alerting"):
            detail += "; its alert rule differs: the Flink job reads the rule at start, restart it to apply"
        return [self._event(role, result, new.model.version, detail)]

    def _notify(self, role: str, old: Optional[Loaded], new: Optional[Loaded]) -> None:
        if self.on_change:
            try:
                self.on_change(role, old, new)
            except Exception:  # metrics must never break a reload
                log.exception("on_change failed")

    # ------------------------------------------------------------------ background
    def start(self, interval_s: float) -> threading.Thread:
        def loop() -> None:
            while True:
                time.sleep(interval_s)
                try:
                    self.refresh()
                except Exception:
                    log.exception("model refresh failed")
        t = threading.Thread(target=loop, name="model-reloader", daemon=True)
        t.start()
        return t

    def describe(self) -> Json:
        return {"champion": self.champion.describe(),
                "challenger": self.challenger.describe() if self.challenger else None,
                "serving_contract": {"window_seconds": self.contract["window_seconds"],
                                     "n_features": len(self.contract["feature_names"])},
                "shadow": self.shadow.describe() if self.challenger else None,
                "events": list(self.events)}
