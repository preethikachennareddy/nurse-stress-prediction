"""schemas/data_contract.json against everything that enforces it: the Avro schema, the Python
validation in scripts/common.py, the pandera checks used in training (stress_ml.quality).
EventValidator.java is checked against the same file by DataContractTest.java."""
import json
import os
import sys

import numpy as np
import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import common  # noqa: E402
from stress_ml import quality  # noqa: E402
from stress_ml.features import FEATURE_NAMES, windowed_features  # noqa: E402
from stress_ml.synthetic import make  # noqa: E402

CONTRACT = quality.CONTRACT
FIELDS = CONTRACT["event"]["fields"]
SENSORS = ("X", "Y", "Z", "EDA", "HR", "TEMP")


def avro_fields():
    with open(os.path.join(ROOT, CONTRACT["event"]["avro_schema"]), encoding="utf-8") as fh:
        return {f["name"]: f for f in json.load(fh)["fields"]}


def test_every_avro_field_is_in_the_contract_and_nullable_with_a_default():
    # Every field is ["null", T] with default null: a null required field must reach the
    # validator (and the DLQ as missing_field), not fail decoding; defaults keep BACKWARD working.
    avro = avro_fields()
    assert set(avro) == set(FIELDS)
    for name, f in FIELDS.items():
        assert avro[name]["type"] == ["null", f["type"]], name
        assert "default" in avro[name] and avro[name]["default"] is None, name


def test_python_validation_uses_the_contract_ranges():
    assert common.RANGES == {c: (FIELDS[c]["min"], FIELDS[c]["max"]) for c in SENSORS}
    assert common.NURSE_ID.pattern == FIELDS["id"]["pattern"]
    assert common.SITE_ID.pattern == FIELDS["site"]["pattern"]


@pytest.mark.parametrize("col", SENSORS)
def test_boundaries_are_inclusive_in_python_validation(col):
    rec = {"X": 1.0, "Y": 1.0, "Z": 1.0, "EDA": 1.0, "HR": 70.0, "TEMP": 33.0, "id": "6D",
           "datetime": "2020-07-08 14:03:00.250"}
    for v, ok in ((FIELDS[col]["min"], True), (FIELDS[col]["max"], True),
                  (FIELDS[col]["min"] - 0.01, False), (FIELDS[col]["max"] + 0.01, False)):
        assert (common.validated({**rec, col: v}) is not None) == ok, (col, v)


def rows(n=100, **over):
    df = pd.DataFrame({"id": ["6D"] * n, "ts_ms": np.arange(n, dtype=np.int64) * 31,
                       "X": 1.0, "Y": 2.0, "Z": 60.0, "EDA": 0.8, "HR": 80.0, "TEMP": 33.0, "label": 0})
    for k, v in over.items():
        df.loc[: len(v) - 1, k] = v
    return df


def test_check_raw_drops_what_the_live_pipeline_would_dead_letter_and_says_why():
    df = rows(HR=[300.0, 10.0], TEMP=[33.0, 33.0, 60.0])
    df.loc[3, "id"] = "bad id!"
    kept, report = quality.check_raw(df)
    assert len(kept) == 96 and report["rows_dropped"] == 4
    assert report["failures_by_rule"] == {"HR:in_range(25, 250)": 2, "TEMP:in_range(15, 45)": 1,
                                          "id:str_matches('^[A-Za-z0-9_-]{1,32}$')": 1}
    assert report["contract_version"] == CONTRACT["contract_version"]


def test_check_raw_fails_when_most_rows_break_the_contract():
    with pytest.raises(quality.DataQualityError, match="Wrong units"):
        quality.check_raw(rows(TEMP=[90.0] * 60))  # Fahrenheit, say


def test_check_raw_rejects_foreign_labels_and_missing_columns():
    with pytest.raises(quality.DataQualityError, match="label outside"):
        quality.check_raw(rows(label=[5]))
    with pytest.raises(quality.DataQualityError, match="missing columns"):
        quality.check_raw(rows().drop(columns=["EDA"]))


def test_clean_data_passes_untouched():
    df = rows()
    kept, report = quality.check_raw(df)
    assert report["rows_dropped"] == 0 and report["failures_by_rule"] == {}
    pd.testing.assert_frame_equal(kept, df)


def test_window_invariants_hold_on_the_synthetic_dataset():
    from stress_ml import data as data_mod
    path = os.path.join(ROOT, "tests", "fixtures", "_contract_synthetic.csv")
    make(n_nurses=3, minutes_per_segment=1.0, segments_per_nurse=3).to_csv(path, index=False)
    try:
        df, _ = quality.check_raw(data_mod.load(path))
    finally:
        os.remove(path)
    w = quality.check_windows(windowed_features(df, 30))
    assert len(w) > 0 and set(FEATURE_NAMES) <= set(w.columns)


def test_window_invariant_violations_are_named():
    w = windowed_features(rows(n=4000), 30)
    w.loc[0, "hr_std"] = -1.0
    w.loc[1, "eda_mean"] = w.loc[1, "eda_max"] + 5
    w = pd.concat([w, w.iloc[[2]]], ignore_index=True)
    with pytest.raises(quality.DataQualityError) as e:
        quality.check_windows(w)
    msg = str(e.value)
    assert "'hr_std:greater_than_or_equal_to(0)': 1" in msg
    assert "'eda_min_le_mean_le_max': 1" in msg and "'id,window_start:unique': 2" in msg


def test_cli_writes_a_report(tmp_path):
    path = tmp_path / "merged_data.csv"
    df = make(n_nurses=2, minutes_per_segment=1.0, segments_per_nurse=2)
    df.loc[:9, "HR"] = 400  # ten sensor faults
    df.to_csv(path, index=False)
    out = tmp_path / "quality.json"
    quality.main(["--data", str(path), "--out", str(out)])
    r = json.loads(out.read_text())
    assert r["rows_dropped"] == 10 and r["failures_by_rule"] == {"HR:in_range(25, 250)": 10}
    assert r["windows_checked"] > 0
