"""Loading the labelled Kaggle dataset (merged_data.csv).

Source: Hosseini et al. (2022), "A multimodal sensor dataset for continuous
stress detection of nurses in a hospital", via Kaggle
priyankraval/nurse-stress-prediction-wearable-sensors.
"""
from __future__ import annotations

import os
from typing import Optional

import numpy as np
import pandas as pd

KAGGLE_DATASET = "priyankraval/nurse-stress-prediction-wearable-sensors"
KAGGLE_FILE = "merged_data.csv"
SENSOR_COLS = ["X", "Y", "Z", "EDA", "HR", "TEMP"]


def _clean(col: str) -> str:
    return str(col).strip().lstrip("@#").strip().lower()


def download() -> str:
    import kagglehub  # optional dependency, only needed without --data

    path = kagglehub.dataset_download(KAGGLE_DATASET)
    csv = os.path.join(path, KAGGLE_FILE)
    if not os.path.exists(csv):
        raise FileNotFoundError(f"{KAGGLE_FILE} not found in {path}")
    return csv


def load(path: Optional[str] = None, max_rows: Optional[int] = None) -> pd.DataFrame:
    """Returns columns id (str), ts_ms (int64), X, Y, Z, EDA, HR, TEMP (float32), label (int8),
    sorted by nurse and time.

    Fixes applied:
      * Nurse ids are read as strings. Read naively, pandas parses '83', '94' and
        '15' as numbers in some chunks and strings in others, so the same nurse
        shows up as two ids and leaks across a nurse-level split.
      * Rows with missing sensor values or labels are dropped.
    """
    path = path or download()
    header = pd.read_csv(path, nrows=0).columns
    rename = {c: _clean(c) for c in header}
    as_text = {c: str for c in header if _clean(c) in ("id", "datetime")}
    df = pd.read_csv(path, dtype=as_text, nrows=max_rows, low_memory=False)
    df = df.rename(columns=rename)
    df = df.rename(columns={c: c.upper() for c in ("x", "y", "z", "eda", "hr", "temp")})
    missing = [c for c in [*SENSOR_COLS, "id", "datetime", "label"] if c not in df.columns]
    if missing:
        raise ValueError(f"{path} is missing columns {missing}; found {list(df.columns)}")

    df["id"] = df["id"].astype(str).str.strip()
    df["id"] = df["id"].str.replace(r"\.0$", "", regex=True)  # '83.0' -> '83'
    for c in SENSOR_COLS:
        df[c] = pd.to_numeric(df[c], errors="coerce").astype(np.float32)
    df["label"] = pd.to_numeric(df["label"], errors="coerce")
    df = df.dropna(subset=[*SENSOR_COLS, "label", "datetime"])
    df["label"] = df["label"].astype(np.int8)
    ts = pd.to_datetime(df["datetime"], format="ISO8601", utc=True)
    # Unit-safe: pandas may store datetimes as ns, us or s depending on version/input.
    epoch = pd.Timestamp("1970-01-01", tz="UTC")
    df["ts_ms"] = ((ts - epoch) // pd.Timedelta(milliseconds=1)).astype(np.int64)
    df = df.drop(columns=["datetime"])
    df = df.sort_values(["id", "ts_ms"], kind="mergesort").reset_index(drop=True)
    return df[["id", "ts_ms", *SENSOR_COLS, "label"]]
