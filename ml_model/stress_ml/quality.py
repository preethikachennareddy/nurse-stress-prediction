"""Data quality checks (pandera), built from schemas/data_contract.json.

Two checkpoints in training:

    raw rows  check_raw(df)     -> (rows the live pipeline would accept, report)
              Rows outside the event contract (ranges, id pattern) are dropped, because the
              Flink job dead-letters them and never scores them: training on them would train
              on data the model is never served. Structural problems (missing columns, labels
              outside 0..2) raise. More than warn_invalid_fraction dropped logs a warning; more
              than fail_invalid_fraction raises (wrong units or a different file).
    windows   check_windows(df) -> df, or raises
              The invariants every window must satisfy (finite features, std >= 0,
              min <= mean <= max, n_events >= 1, unique keys). A failure here is a bug.

Each check is named after the contract rule, so a report says which rule failed and how often.
"""
from __future__ import annotations

import json
import logging
import os
from typing import Any, Dict, Optional, Tuple

import numpy as np
import pandas as pd
import pandera.pandas as pa

from .features import CHANNELS, FEATURE_NAMES

log = logging.getLogger(__name__)
CONTRACT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "schemas",
                             "data_contract.json")
SENSORS = ("X", "Y", "Z", "EDA", "HR", "TEMP")
window_keys = ("id", "window_start")


class DataQualityError(ValueError):
    pass


def load_contract(path: Optional[str] = None) -> Dict[str, Any]:
    with open(path or CONTRACT_PATH, encoding="utf-8") as fh:
        contract: Dict[str, Any] = json.load(fh)
    return contract


CONTRACT = load_contract()


def raw_schema(contract: Dict[str, Any] = CONTRACT) -> pa.DataFrameSchema:
    """Row-level rules for training data (columns as returned by data.load)."""
    f = contract["event"]["fields"]
    cols: Dict[str, pa.Column] = {
        c: pa.Column(float, pa.Check.in_range(f[c]["min"], f[c]["max"]), nullable=False,
                     description=f"{f[c]['description']} ({f[c]['unit']})")
        for c in SENSORS
    }
    cols["id"] = pa.Column(str, pa.Check.str_matches(f["id"]["pattern"]), nullable=False)
    cols["ts_ms"] = pa.Column(np.int64, nullable=False)
    cols["label"] = pa.Column(int, pa.Check.isin(contract["training"]["label"]["values"]), nullable=False)
    return pa.DataFrameSchema(cols, coerce=True, strict=False, name="raw_events")


def _ordered(c: str) -> pa.Check:
    def ok(df: pd.DataFrame) -> pd.Series:
        return (df[f"{c}_min"] <= df[f"{c}_mean"] + 1e-9) & (df[f"{c}_mean"] <= df[f"{c}_max"] + 1e-9)
    return pa.Check(ok, name=f"{c}_min_le_mean_le_max")


def window_schema(contract: Dict[str, Any] = CONTRACT) -> pa.DataFrameSchema:
    """Invariants of the window feature table (stress_ml.features.windowed_features)."""
    cols: Dict[str, pa.Column] = {
        n: pa.Column(float, [pa.Check(lambda s: np.isfinite(s), element_wise=False, name="finite")]
                     + ([pa.Check.ge(0)] if n.endswith("_std") else []),
                     nullable=False)
        for n in FEATURE_NAMES
    }
    cols["n_events"] = pa.Column(int, pa.Check.ge(1), nullable=False)
    cols["window_start"] = pa.Column(np.int64, nullable=False)
    checks = [_ordered(c.lower()) for c in CHANNELS]
    return pa.DataFrameSchema(cols, checks=checks, strict=False, name="window_features",
                              unique=list(window_keys))


def _failure_counts(err: pa.errors.SchemaErrors) -> Dict[str, int]:
    """{"column:check": rows failing}; table-wide checks are counted once per row, not per column."""
    out: Dict[str, int] = {}
    fc = err.failure_cases
    for (ctx, col, check), g in fc.groupby(["schema_context", "column", "check"], dropna=False, sort=True):
        if str(check) == "multiple_fields_uniqueness":
            key, n = f"{','.join(window_keys)}:unique", g["index"].nunique()
        elif ctx == "DataFrameSchema":
            key, n = str(check), g["index"].nunique()
        else:
            key, n = f"{col}:{check}", len(g)
        out[key] = max(out.get(key, 0), int(n))
    return out


def check_raw(df: pd.DataFrame, contract: Dict[str, Any] = CONTRACT) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Rows that satisfy the event contract, and a report of what was dropped and why."""
    missing = [c for c in (*SENSORS, "id", "ts_ms", "label") if c not in df.columns]
    if missing:
        raise DataQualityError(f"training data is missing columns {missing}")
    schema = raw_schema(contract)
    labels = contract["training"]["label"]["values"]
    bad_labels = int((~df["label"].isin(labels)).sum())
    if bad_labels:
        raise DataQualityError(f"{bad_labels} rows have a label outside {labels}: not this dataset's labels")
    try:
        schema.validate(df, lazy=True)
        failures: Dict[str, int] = {}
        keep = pd.Series(True, index=df.index)
    except pa.errors.SchemaErrors as err:
        failures = _failure_counts(err)
        idx = err.failure_cases["index"].dropna().unique()
        keep = ~df.index.isin(idx)
    n, dropped = len(df), int((~keep).sum())
    frac = dropped / n if n else 0.0
    report = {"contract_version": contract["contract_version"], "rows_in": n, "rows_dropped": dropped,
              "fraction_dropped": round(frac, 6), "failures_by_rule": failures,
              "rows_dropped_by_nurse": {str(k): int(v) for k, v in
                                        df.loc[~keep, "id"].value_counts().items()}}
    t = contract["training"]
    if frac > t["fail_invalid_fraction"]:
        raise DataQualityError(f"{frac:.1%} of rows break the event contract (limit "
                               f"{t['fail_invalid_fraction']:.0%}): {failures}. Wrong units or a different file?")
    if frac > t["warn_invalid_fraction"]:
        log.warning("%.1f%% of training rows break the event contract and are dropped: %s", 100 * frac, failures)
    elif dropped:
        log.info("dropped %d of %d training rows that break the event contract: %s", dropped, n, failures)
    return df.loc[keep].reset_index(drop=True), report


def check_windows(df: pd.DataFrame, contract: Dict[str, Any] = CONTRACT) -> pd.DataFrame:
    try:
        return window_schema(contract).validate(df, lazy=True)
    except pa.errors.SchemaErrors as err:
        raise DataQualityError(f"window features break their invariants: {_failure_counts(err)}") from err


def main(argv: Optional[list] = None) -> None:
    import argparse

    from . import data as data_mod
    from .features import windowed_features

    ap = argparse.ArgumentParser(description="Check a training file against schemas/data_contract.json")
    ap.add_argument("--data", required=True, help="path to merged_data.csv")
    ap.add_argument("--max-rows", type=int)
    ap.add_argument("--window", type=int, default=30)
    ap.add_argument("--out", help="write the report as JSON here")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    kept, report = check_raw(data_mod.load(args.data, max_rows=args.max_rows))
    windows = check_windows(windowed_features(kept, args.window))
    report["windows_checked"] = int(len(windows))
    report["window_seconds"] = args.window
    text = json.dumps(report, indent=2)
    print(text)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            fh.write(text + "\n")


if __name__ == "__main__":
    main()
