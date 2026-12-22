"""Loads the exported LightGBM model and its metadata (feature contract,
window size, training reference distributions for drift)."""
from __future__ import annotations

import json
import math
import os
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping

import lightgbm as lgb
import numpy as np
import numpy.typing as npt

from .calibration import apply as apply_calibration

STRESS_LABELS = {0: "no_stress", 1: "moderate_stress", 2: "high_stress"}


class FeatureError(ValueError):
    pass


@dataclass
class StressModel:
    booster: lgb.Booster
    metadata: Dict[str, Any]

    @property
    def feature_names(self) -> List[str]:
        return [str(n) for n in self.metadata["feature_names"]]

    @property
    def window_seconds(self) -> int:
        return int(self.metadata["window_seconds"])

    @property
    def version(self) -> str:
        return str(self.metadata["model_version"])

    @classmethod
    def load(cls, model_dir: str) -> "StressModel":
        with open(os.path.join(model_dir, "metadata.json"), encoding="utf-8") as f:
            metadata = json.load(f)
        booster = lgb.Booster(model_file=os.path.join(model_dir, "model.txt"))
        if list(booster.feature_name()) != list(metadata["feature_names"]):
            raise RuntimeError("model.txt and metadata.json disagree on feature order")
        return cls(booster, metadata)

    def vectorize(self, features: Mapping[str, float]) -> npt.NDArray[np.float64]:
        missing = [n for n in self.feature_names if n not in features]
        if missing:
            raise FeatureError(f"missing features: {missing}")
        row = []
        for n in self.feature_names:
            v = float(features[n])
            if not math.isfinite(v):
                raise FeatureError(f"feature {n} is not finite")
            row.append(v)
        return np.asarray(row, dtype=np.float64).reshape(1, -1)

    @property
    def calibration(self) -> Dict[str, Any]:
        cal: Dict[str, Any] = self.metadata.get("calibration") or {"method": "none"}
        return cal

    def predict_proba(self, features: Mapping[str, float]) -> Dict[int, float]:
        """Calibrated class probabilities (identity if the model ships no calibrator)."""
        raw = np.asarray(self.booster.predict(self.vectorize(features)), dtype=np.float64)
        probs = apply_calibration(self.calibration, raw)[0]
        return {i: float(p) for i, p in enumerate(probs)}
