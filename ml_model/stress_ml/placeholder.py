"""Writes a tiny placeholder model trained on synthetic data, so the stack can
run before the real training run. Its version starts with SYNTHETIC- and the
API logs a warning when serving it.

    python -m stress_ml.placeholder
    python -m stress_ml.placeholder --variant challenger --out ../tests/fixtures/models/challenger

The challenger variant (more, deeper trees, another seed) is a second, different model
with the same serving contract, used to test registry promotion and shadow scoring.
"""
import argparse
import json
import os
from datetime import datetime, timezone

from lightgbm import LGBMClassifier

from .data import load
from .features import FEATURE_NAMES, windowed_features
from .synthetic import make
from .train import HERE, build_metadata

WINDOW_S = 30


VARIANTS = {
    "placeholder": dict(n_estimators=10, num_leaves=4, random_state=0),
    "challenger": dict(n_estimators=30, num_leaves=8, random_state=7),
}


def main(out: str = os.path.join(HERE, "artifacts"), variant: str = "placeholder") -> None:
    hp = VARIANTS[variant]
    os.makedirs(out, exist_ok=True)
    cache = os.path.join(HERE, ".cache")
    os.makedirs(cache, exist_ok=True)
    path = os.path.join(cache, "synthetic_merged_data.csv")
    make().to_csv(path, index=False)
    w = windowed_features(load(path), WINDOW_S)
    x, y = w[list(FEATURE_NAMES)], w["label"].to_numpy()
    model = LGBMClassifier(objective="multiclass", learning_rate=0.3, min_child_samples=5, verbose=-1,
                           **hp).fit(x, y)
    model.booster_.save_model(os.path.join(out, "model.txt"))
    md = build_metadata(x, model.predict(x), version=f"SYNTHETIC-{variant}-w{WINDOW_S}",
                        window_s=WINDOW_S, trained_at=datetime.now(timezone.utc),
                        nurses=sorted(w["id"].unique()), synthetic=True,
                        evaluation={"cv": "none (placeholder)"})
    with open(os.path.join(out, "metadata.json"), "w", encoding="utf-8") as fh:
        json.dump(md, fh, indent=2)
    print("placeholder model written to", out)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--variant", choices=sorted(VARIANTS), default="placeholder")
    ap.add_argument("--out", default=os.path.join(HERE, "artifacts"))
    a = ap.parse_args()
    main(a.out, a.variant)
