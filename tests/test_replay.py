import os
import random
from datetime import datetime, timezone

import avro.errors
import pytest

from replay import (
    MALFORMED_KINDS,
    SAMPLE_INTERVAL_S,
    decode_avro,
    encode_avro,
    events_from_rows,
    format_ts,
    load_schema,
    make_malformed,
    site_for,
)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCHEMA = load_schema(os.path.join(ROOT, "schemas", "sensor_event.avsc"))


def rows(times):
    return [{"X": "1", "Y": "2", "Z": "60", "EDA": "0.5", "HR": "88", "TEMP": "33", "datetime": t} for t in times]


def test_avro_round_trip_with_shared_schema():
    rec = {"X": 1.0, "Y": 2.0, "Z": 60.0, "EDA": 0.5, "HR": 88.0, "TEMP": 33.0, "id": "6D",
           "datetime": "2020-07-16 14:49:00.031", "site": "ward-a", "battery_level": 87.5}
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
        with pytest.raises(avro.errors.AvroException):  # truncated: the reader runs out of bytes
            decode_avro(payload, SCHEMA)
        return
    d = decode_avro(payload, SCHEMA)
    if kind == "missing_field":
        assert d["HR"] is None
    elif kind == "out_of_range":
        assert not 25 <= d["HR"] <= 250
    elif kind == "bad_timestamp":
        assert d["datetime"] == "not-a-timestamp"


def _reference_encode(record, schema):
    import io

    import avro.io
    buf = io.BytesIO()
    avro.io.DatumWriter(schema).write(record, avro.io.BinaryEncoder(buf))
    return buf.getvalue()


@pytest.mark.parametrize("kind", (None,) + MALFORMED_KINDS)
def test_fast_encoder_writes_the_same_bytes_as_the_reference_library(kind):
    # The producer encodes with fastavro for speed; Flink was written against the Avro spec.
    # Same bytes as the reference writer for good records, nulls and every malformed kind.
    rng = random.Random(3)
    rec = {"X": -1.5, "Y": None, "Z": 63.0, "EDA": 0.0, "HR": 78.25, "TEMP": None, "id": "6D-07",
           "datetime": "2026-12-22 04:00:00.031", "site": None}
    if kind is None:
        assert encode_avro(rec, SCHEMA) == _reference_encode(rec, SCHEMA)
    elif kind != "corrupt_bytes":
        bad = make_malformed(rec, SCHEMA, kind, rng)
        assert decode_avro(bad, SCHEMA) != rec
        assert bad == _reference_encode(decode_avro(bad, SCHEMA), SCHEMA)


def test_sender_waits_instead_of_dropping_when_the_queue_is_full(monkeypatch):
    import sys
    import types

    calls = {"produce": 0, "poll": []}

    class FakeProducer:
        def __init__(self, conf):
            assert conf["acks"] == "all" and conf["enable.idempotence"] is True
            assert conf["partitioner"] == "murmur2_random"

        def produce(self, topic, key, value, on_delivery):
            calls["produce"] += 1
            if calls["produce"] <= 2:
                raise BufferError("queue full")
            on_delivery("broker down" if value == b"bad" else None, None)

        def poll(self, timeout):
            calls["poll"].append(timeout)

        def flush(self):
            pass

    monkeypatch.setitem(sys.modules, "confluent_kafka", types.SimpleNamespace(Producer=FakeProducer))
    import producer
    s = producer.Sender("kafka:9092")
    s.send("t", b"k", b"v")
    assert calls["produce"] == 3 and calls["poll"] == [0.05, 0.05, 0]
    s.send("t", b"k", b"bad")
    assert s.errors == 1


def test_the_two_replay_nurses_hash_to_different_partitions_under_murmur2():
    # With the Java-compatible partitioner the two replay nurses use both partitions of the
    # 2-partition topic. scripts/integration_test.py checks that both partitions get data.
    from kafka.partitioner.default import murmur2
    assert {(murmur2(k) & 0x7FFFFFFF) % 2 for k in (b"6D", b"BG")} == {0, 1}


def test_virtual_nurses_are_spread_over_sites_round_robin():
    assert site_for([], 0, 0, 1) is None
    # Two recordings, no fan-out: 6D -> ward-a, BG -> ward-b.
    assert [site_for(["ward-a", "ward-b"], r, 0, 1) for r in (0, 1)] == ["ward-a", "ward-b"]
    # Fan-out 3 over 2 sites: nurse r*3+k.
    got = [site_for(["a", "b"], r, k, 3) for r in (0, 1) for k in range(3)]
    assert got == ["a", "b", "a", "b", "a", "b"]


def test_v2_bytes_are_the_v1_bytes_plus_the_site_field():
    # Why Flink can read both: "site" is appended, so a v1 record is a strict prefix of the v2
    # record with site=null (1 byte: union branch 0). schemas/history keeps v1 for the fallback.
    v1 = load_schema(os.path.join(ROOT, "schemas", "history", "sensor_event.v1.avsc"))
    rec = {"X": 1.0, "Y": 2.0, "Z": 60.0, "EDA": 0.5, "HR": 88.0, "TEMP": 33.0, "id": "6D",
           "datetime": "2020-07-16 14:49:00.031"}
    old = encode_avro(rec, v1)
    v2 = load_schema(os.path.join(ROOT, "schemas", "history", "sensor_event.v2.avsc"))
    new = encode_avro({**rec, "site": None}, v2)
    assert new == old + b"\x00"
    assert [f.name for f in v2.fields][:-1] == [f.name for f in v1.fields]
    assert v2.fields[-1].name == "site" and v2.fields[-1].has_default
    # v3 appends battery_level the same way (tests/test_schema_registry.py).
    assert encode_avro({**rec, "site": None, "battery_level": None}, SCHEMA) == new + b"\x00"
