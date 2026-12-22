"""Synthetic stand-in for merged_data.csv, same columns and sampling rate.

Used by the tests and by `train --synthetic` to check the whole pipeline end
to end without the real dataset. Stress raises EDA and HR and slightly lowers
skin temperature, with a per-nurse baseline offset, so a model can learn
something but nurse-level splits are harder than random ones (as in the real
data). Numbers produced from this data mean nothing.
"""
from __future__ import annotations

import numpy as np
import pandas as pd


def make(n_nurses: int = 6, minutes_per_segment: float = 3.0, segments_per_nurse: int = 6,
         seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    rows = []
    hz = 32
    for n in range(n_nurses):
        nurse = f"N{n:02d}"
        base_hr = rng.normal(80, 8)
        base_eda = abs(rng.normal(1.0, 0.6))
        base_temp = rng.normal(32.5, 1.0)
        t0 = pd.Timestamp("2020-07-01", tz="UTC") + pd.Timedelta(days=n)
        t = t0
        for _ in range(segments_per_nurse):
            label = int(rng.integers(0, 3))
            k = int(minutes_per_segment * 60 * hz)
            ts = t + pd.to_timedelta(np.arange(k) / hz, unit="s")
            hr = base_hr + 8 * label + rng.normal(0, 4, k)
            eda = np.clip(base_eda + 0.5 * label + rng.normal(0, 0.15, k), 0, None)
            temp = base_temp - 0.3 * label + rng.normal(0, 0.05, k)
            acc = rng.integers(-60, 61, size=(k, 3)) + np.array([0, 0, 60])
            rows.append(pd.DataFrame({
                "X": acc[:, 0], "Y": acc[:, 1], "Z": np.clip(acc[:, 2], -128, 127),
                "EDA": eda, "HR": hr, "TEMP": temp, "id": nurse,
                "datetime": ts.strftime("%Y-%m-%d %H:%M:%S.%f"), "label": float(label),
            }))
            t = ts[-1] + pd.Timedelta(seconds=rng.integers(1, 600))
    return pd.concat(rows, ignore_index=True)


if __name__ == "__main__":
    import sys
    make().to_csv(sys.argv[1] if len(sys.argv) > 1 else "synthetic_merged_data.csv", index=False)
