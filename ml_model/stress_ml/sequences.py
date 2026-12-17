"""Raw-signal inputs for the CNN.

Each window becomes a (channels, steps) array, resampled to 4 Hz by averaging
0.25 s bins. 4 Hz is the native rate of EDA and TEMP on the Empatica E4 (HR
is 1 Hz); the 32 Hz accelerometer is summarised per bin by the mean and std
of its magnitude, so movement bursts are not averaged away.

Channels: ACC_mean, ACC_std, EDA, HR, TEMP
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from .features import acc_magnitude

SEQ_CHANNELS = ("ACC_mean", "ACC_std", "EDA", "HR", "TEMP")
BIN_MS = 250


def build(df: pd.DataFrame, windows: pd.DataFrame, window_s: int) -> np.ndarray:
    """Return float32 array (n_windows, 5, window_s * 4), aligned row-for-row
    with `windows` (the output of features.windowed_features)."""
    steps = window_s * 1000 // BIN_MS
    d = pd.DataFrame({
        "id": df["id"].to_numpy(),
        "bin": df["ts_ms"].to_numpy(np.int64) // BIN_MS,
        "ACC": acc_magnitude(df["X"].to_numpy(np.float64), df["Y"].to_numpy(np.float64),
                             df["Z"].to_numpy(np.float64)),
        "EDA": df["EDA"].to_numpy(np.float64),
        "HR": df["HR"].to_numpy(np.float64),
        "TEMP": df["TEMP"].to_numpy(np.float64),
    })
    b = d.groupby(["id", "bin"], sort=False).agg(
        ACC_mean=("ACC", "mean"), ACC_std=("ACC", "std"),
        EDA=("EDA", "mean"), HR=("HR", "mean"), TEMP=("TEMP", "mean")).reset_index()
    b["ACC_std"] = b["ACC_std"].fillna(0.0)
    bin_ms = b["bin"].to_numpy(np.int64) * BIN_MS
    w_ms = window_s * 1000
    b["window_start"] = (bin_ms // w_ms) * w_ms
    b["pos"] = ((bin_ms - b["window_start"].to_numpy()) // BIN_MS).astype(np.int64)

    key = windows[["id", "window_start"]].reset_index(drop=True).copy()
    key["row"] = np.arange(len(key))
    b = b.merge(key, on=["id", "window_start"], how="inner")

    out = np.full((len(key), len(SEQ_CHANNELS), steps), np.nan, dtype=np.float32)
    rows = b["row"].to_numpy()
    pos = b["pos"].to_numpy()
    for c, name in enumerate(SEQ_CHANNELS):
        out[rows, c, pos] = b[name].to_numpy(np.float32)
    return _fill_gaps(out)


def _fill_gaps(x: np.ndarray) -> np.ndarray:
    """Forward-fill missing bins inside each window, then back-fill the start."""
    n, c, t = x.shape
    flat = x.reshape(n * c, t)
    mask = np.isnan(flat)
    idx = np.where(~mask, np.arange(t), 0)
    np.maximum.accumulate(idx, axis=1, out=idx)
    filled = flat[np.arange(n * c)[:, None], idx]
    # Leading NaNs: use the first observed value.
    first = np.argmax(~np.isnan(filled), axis=1)
    lead = np.isnan(filled)
    filled[lead] = filled[np.arange(n * c), first][np.nonzero(lead)[0]]
    return np.nan_to_num(filled, nan=0.0).reshape(n, c, t)
