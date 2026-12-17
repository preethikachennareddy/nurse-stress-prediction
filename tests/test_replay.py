import os
import random
from datetime import datetime, timezone

import pytest

from replay import (MALFORMED_KINDS, SAMPLE_INTERVAL_S, decode_avro, encode_avro, events_from_rows,
                    format_ts, load_schema, make_malformed)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCHEMA = load_schema(os.path.join(ROOT, "schemas", "sensor_event.avsc"))


def rows(times):
    return [{"X": "1", "Y": "2", "Z": "60", "EDA": "0.5", "HR": "88", "TEMP": "33", "datetime": t} for t in times]


def test_avro_round_trip_with_shared_schema():
    rec = {"X": 1.0, "Y": 2.0, "Z": 60.0, "EDA": 0.5, "HR": 88.0, "TEMP": 33.0, "id": "6D",
           "datetime": "2020-07-16 14:49:00.031"}
    assert decode_avro(encode_avro(rec, SCHEMA), SCHEMA) == rec


def test_offsets_keep_32hz_spacing_and_collapse_long_gaps():
    ev = list(events_from_rows(rows([
        "2020-07-16 14:49:00.000000000",
        "2020-07-16 14:49:00.031249920",
        "2020-07-16 16:00:00.000000000",   # device was off for an hour
        "2020-07-16 15:59:59.000000000",   # out-of-order source row
    ]), "6D"))
    assert ev[1].offset_s == pytest.approx(0.03125, abs=1e-5)
    assert ev[2].offset_s == pytest.approx(ev[1].offset_s + SAMPLE_INTERVAL_S)
    assert ev[3].offset_s == ev[2].offset_s


def test_timestamps_are_millisecond_utc():
    assert format_ts(datetime(2020, 7, 16, 14, 49, 0, 31250, tzinfo=timezone.utc)) == "2020-07-16 14:49:00.031"


@pytest.mark.parametrize("kind", MALFORMED_KINDS)
def test_malformed_messages_are_actually_invalid(kind):
    rec = {"X": 1.0, "Y": 2.0, "Z": 60.0, "EDA": 0.5, "HR": 88.0, "TEMP": 33.0, "id": "6D",
           "datetime": "2020-07-16 14:49:00.031"}
    payload = make_malformed(rec, SCHEMA, kind, random.Random(0))
    if kind == "corrupt_bytes":
        with pytest.raises(Exception):
            decode_avro(payload, SCHEMA)
        return
    d = decode_avro(payload, SCHEMA)
    if kind == "missing_field":
        assert d["HR"] is None
    elif kind == "out_of_range":
        assert not 25 <= d["HR"] <= 250
    elif kind == "bad_timestamp":
        assert d["datetime"] == "not-a-timestamp"
