"""
Pure helpers for replaying recorded E4 sensor data into Kafka.

Kept free of Kafka so it can be unit tested (tests/test_replay.py).

Event-time model
----------------
The original recordings are sampled at 32 Hz (one row every 31.25 ms). Each
event keeps its original spacing: event_time = run_start + offset, where offset
is the time since the first row of that nurse's recording. Gaps longer than
MAX_GAP_S (the device was off, or a new shift started) are collapsed to one
sample interval, so the replay does not sleep for days.

This matters for the model: a 30 s window in Flink must contain 30 s of real
physiology, which is what the model was trained on.
"""
from __future__ import annotations

import io
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Iterator, Optional

import avro.io
import avro.schema
import fastavro

SAMPLE_INTERVAL_S = 1.0 / 32.0
MAX_GAP_S = 2.0
TS_FORMAT = "%Y-%m-%d %H:%M:%S.%f"

MALFORMED_KINDS = ("corrupt_bytes", "missing_field", "out_of_range", "bad_timestamp")


def load_schema(path: str) -> avro.schema.Schema:
    with open(path, "r", encoding="utf-8") as f:
        return avro.schema.parse(f.read())


_FAST_SCHEMAS: dict = {}


def encode_avro(record: dict, schema: avro.schema.Schema) -> bytes:
    """Avro binary encoding (no container header), as Flink's deserializer expects.

    Uses fastavro (compiled): 8x cheaper than the reference `avro` writer, which made
    the replay producer, not the pipeline, the bottleneck at LOAD_MULTIPLIER 100
    (docs/benchmarks.md). The bytes are identical; tests decode them with the reference
    library.
    """
    fast = _FAST_SCHEMAS.get(id(schema))
    if fast is None:
        fast = _FAST_SCHEMAS[id(schema)] = (schema, fastavro.parse_schema(schema.to_json()))
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, fast[1], record)
    return buf.getvalue()


def decode_avro(payload: bytes, schema: avro.schema.Schema) -> dict:
    return avro.io.DatumReader(schema).read(avro.io.BinaryDecoder(io.BytesIO(payload)))


def format_ts(ts: datetime) -> str:
    """Millisecond precision, UTC, matching the Flink parser."""
    return ts.astimezone(timezone.utc).strftime(TS_FORMAT)[:-3]


def parse_csv_ts(raw: str) -> datetime:
    # Source rows look like '2020-07-16 14:49:00.031249920' (nanoseconds).
    base, _, frac = raw.partition(".")
    frac = (frac + "000000")[:6]
    return datetime.strptime(f"{base}.{frac}", TS_FORMAT).replace(tzinfo=timezone.utc)


def _float(v: str) -> Optional[float]:
    return float(v) if v not in ("", None) else None


@dataclass
class Event:
    nurse_id: str
    offset_s: float  # seconds since run start, after gap compression
    X: Optional[float]
    Y: Optional[float]
    Z: Optional[float]
    EDA: Optional[float]
    HR: Optional[float]
    TEMP: Optional[float]

    def to_record(self, run_start: datetime, nurse_id: Optional[str] = None, site: Optional[str] = None) -> dict:
        return {
            "X": self.X, "Y": self.Y, "Z": self.Z,
            "EDA": self.EDA, "HR": self.HR, "TEMP": self.TEMP,
            "id": nurse_id or self.nurse_id,
            "datetime": format_ts(run_start + timedelta(seconds=self.offset_s)),
            "site": site,
        }


def site_for(sites: list, recording_index: int, copy: int, multiplier: int) -> Optional[str]:
    """Spread virtual nurses over sites round-robin: recording r, copy k is nurse
    r * multiplier + k. No sites configured: None (the pipeline's default site)."""
    if not sites:
        return None
    return sites[(recording_index * multiplier + copy) % len(sites)]


def battery_level(offset_s: float) -> float:
    """Simulated wearable battery (the dataset has none): starts at 100%, drains 10% per hour
    of event time, never below 5%. Only for the schema-evolution demo (field battery_level)."""
    return round(max(5.0, 100.0 - offset_s / 360.0), 1)


def events_from_rows(rows, nurse_id: str) -> Iterator[Event]:
    """Turn CSV rows into events with compressed offsets. Out-of-order source
    rows (there are 3 in BG.csv) are clamped so offsets never go backwards."""
    prev_src: Optional[datetime] = None
    offset = 0.0
    for row in rows:
        src = parse_csv_ts(row["datetime"])
        if prev_src is not None:
            gap = (src - prev_src).total_seconds()
            if gap <= 0:
                gap = 0.0
            elif gap > MAX_GAP_S:
                gap = SAMPLE_INTERVAL_S
            offset += gap
        prev_src = src
        yield Event(nurse_id, offset, _float(row["X"]), _float(row["Y"]), _float(row["Z"]),
                    _float(row["EDA"]), _float(row["HR"]), _float(row["TEMP"]))


def make_malformed(record: dict, schema: avro.schema.Schema, kind: str, rng: random.Random) -> bytes:
    """Produce one deliberately bad message. Used to exercise the dead-letter path."""
    rec = dict(record)
    if kind == "corrupt_bytes":
        good = encode_avro(rec, schema)
        # Valid union index for X, then a truncated float: the Avro reader runs out of bytes.
        return good[:3]
    if kind == "missing_field":
        rec["HR"] = None
    elif kind == "out_of_range":
        rec["HR"] = rng.choice([-5.0, 0.0, 999.0])
    elif kind == "bad_timestamp":
        rec["datetime"] = "not-a-timestamp"
    else:
        raise ValueError(kind)
    return encode_avro(rec, schema)


def due_offset(elapsed_wall_s: float, speed: float) -> float:
    """Event-time offset that should have been sent after elapsed_wall_s of wall time."""
    return elapsed_wall_s * speed
