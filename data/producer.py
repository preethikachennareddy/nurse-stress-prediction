"""
Replays recorded wearable data into Kafka at real-time speed (or faster).

Environment variables
---------------------
KAFKA_BOOTSTRAP     broker list (default kafka:9092)
TOPIC               target topic (default stress-topic)
REPLAY_SPEED        1.0 = real time. 10 = ten times faster. Event times keep the
                    original 32 Hz spacing either way, so windows stay valid.
LOAD_MULTIPLIER     fan each recording out to N virtual nurses (6D-00 ... 6D-N)
                    to load-test the pipeline without distorting the signals.
SITES               comma-separated site ids; virtual nurses are spread over them
                    round-robin (replay.site_for). Empty: no site (default site).
MALFORMED_RATE      fraction of messages deliberately broken (DLQ demo).
LATE_RATE           fraction of events held back LATE_DELAY_S seconds so they
                    arrive after the watermark (late-data demo).
MAX_EVENTS          stop after this many valid events (0 = unlimited). Used by
                    the integration and checkpoint tests.
PRODUCER_LOOP       restart the recordings when they end (default true).
SCHEMA_REGISTRY_URL Confluent Schema Registry. Set: messages use the Confluent wire format
                    (magic byte + schema id) with ids looked up, never registered, under
                    stress-topic-value (data/register_schemas.py registers them). Empty:
                    plain Avro with the current schema, as before the registry.
PRODUCER_SCHEMA_VERSIONS  comma-separated schema versions (e.g. 2,3); virtual nurses are
                    spread over them round-robin, to show old and new producers side by
                    side. Default: the current version. Needs SCHEMA_REGISTRY_URL.
"""
from __future__ import annotations

import csv
import heapq
import json
import os
import random
import socket
import sys
import time
import zipfile
from collections import Counter
from datetime import datetime, timezone
from io import TextIOWrapper

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from replay import (  # noqa: E402
    MALFORMED_KINDS,
    SAMPLE_INTERVAL_S,
    battery_level,
    encode_avro,
    events_from_rows,
    load_schema,
    make_malformed,
    site_for,
)
from schema_registry import CURRENT_VERSION, SUBJECT, SchemaRegistry, frame, schema_path, schema_text  # noqa: E402

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "stress-topic")
ZIP_PATH = os.getenv("ZIP_PATH", "/data/workers.csv.zip")
SCHEMA_PATH = os.getenv("SCHEMA_PATH", "/schemas/sensor_event.avsc")
NURSE_FILES = os.getenv("NURSE_FILES", "6D.csv,BG.csv").split(",")
REPLAY_SPEED = float(os.getenv("REPLAY_SPEED", "1.0"))
LOAD_MULTIPLIER = int(os.getenv("LOAD_MULTIPLIER", "1"))
SITES = [s.strip() for s in os.getenv("SITES", "").split(",") if s.strip()]
MALFORMED_RATE = float(os.getenv("MALFORMED_RATE", "0.001"))
LATE_RATE = float(os.getenv("LATE_RATE", "0.0005"))
LATE_DELAY_S = float(os.getenv("LATE_DELAY_S", "60"))
MAX_EVENTS = int(os.getenv("MAX_EVENTS", "0"))
LOOP = os.getenv("PRODUCER_LOOP", "true").lower() == "true"
SEED = int(os.getenv("SEED", "7"))
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "")
SCHEMA_VERSIONS = [int(v.strip().lstrip("v")) for v in
                   os.getenv("PRODUCER_SCHEMA_VERSIONS", str(CURRENT_VERSION)).split(",") if v.strip()]


class Writers:
    """Avro schema + registry id per schema version the producer writes."""

    def __init__(self, schema_path_current: str, registry_url: str, versions: list):
        schemas_dir = os.path.dirname(schema_path_current)
        self.framed = bool(registry_url)
        if not self.framed and versions != [CURRENT_VERSION]:
            raise SystemExit("PRODUCER_SCHEMA_VERSIONS needs SCHEMA_REGISTRY_URL")
        self.versions = versions
        self.schemas = {v: load_schema(schema_path(v, schemas_dir)) for v in versions}
        self.ids = {}
        if self.framed:
            reg = SchemaRegistry(registry_url)
            for v in versions:
                self.ids[v] = wait_for_id(reg, schema_text(v, schemas_dir), v)

    def encode(self, version: int, payload_fn) -> bytes:
        payload = payload_fn(self.schemas[version])
        return frame(self.ids[version], payload) if self.framed else payload


def wait_for_id(reg: "SchemaRegistry", schema: str, version: int, retries: int = 90) -> int:
    last = None
    for _ in range(retries):
        try:
            return reg.lookup(SUBJECT, schema)
        except Exception as e:  # registry starting, or schemas not registered yet
            last = e
            time.sleep(2)
    raise RuntimeError(f"schema v{version} not registered under {SUBJECT}: {last}")


def log(**kv):
    print(json.dumps({"ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), **kv}), flush=True)


def wait_for_kafka(bootstrap: str, retries: int = 120) -> None:
    host, port = bootstrap.split(",")[0].split(":")
    for attempt in range(retries):
        try:
            with socket.create_connection((host, int(port)), timeout=3):
                return
        except OSError:
            log(msg="waiting for kafka", attempt=attempt + 1)
            time.sleep(1)
    raise RuntimeError(f"Kafka not reachable at {bootstrap}")


def wait_for_topic(topic: str, retries: int = 60) -> None:
    from confluent_kafka.admin import AdminClient
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    for _ in range(retries):
        if topic in admin.list_topics(timeout=5).topics:
            return
        time.sleep(1)
    raise RuntimeError(f"Topic {topic} does not exist")


class Sender:
    """confluent-kafka (librdkafka) producer: about 7x less CPU per message than
    kafka-python, whose pure-Python send() was the second cost in the replay loop
    (docs/benchmarks.md). Blocks rather than drops when its queue is full."""

    def __init__(self, bootstrap: str):
        from confluent_kafka import Producer
        self.errors = 0
        self._p = Producer({"bootstrap.servers": bootstrap, "acks": "all", "linger.ms": 20,
                            "batch.size": 64 * 1024, "compression.type": "gzip",
                            "enable.idempotence": True,
                            # Java/kafka-python key hashing. librdkafka's default (crc32) put both
                            # replay nurses on one partition, leaving the other idle: windows then
                            # waited for the 30 s idleness timeout before the watermark moved.
                            "partitioner": "murmur2_random"})

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.errors += 1

    def send(self, topic: str, key: bytes, value: bytes) -> None:
        while True:
            try:
                self._p.produce(topic, key=key, value=value, on_delivery=self._on_delivery)
                break
            except BufferError:  # local queue full: wait for the broker to catch up
                self._p.poll(0.05)
        self._p.poll(0)

    def flush(self) -> None:
        self._p.flush()


def merged_stream(zf: zipfile.ZipFile, base_offset: float):
    """Merge all nurse recordings into one stream ordered by event-time offset."""
    streams = []
    for name in NURSE_FILES:
        nurse_id = name.replace(".csv", "")
        reader = csv.DictReader(TextIOWrapper(zf.open(name), encoding="utf-8"))
        streams.append(((ev.offset_s + base_offset, i, ev) for i, ev in
                        enumerate(events_from_rows(reader, nurse_id))))
    return heapq.merge(*streams, key=lambda t: t[0])


def main() -> None:
    rng = random.Random(SEED)
    writers = Writers(SCHEMA_PATH, SCHEMA_REGISTRY_URL, SCHEMA_VERSIONS)
    wait_for_kafka(BOOTSTRAP)
    wait_for_topic(TOPIC)

    producer = Sender(BOOTSTRAP)

    run_start = datetime.now(timezone.utc)
    wall_start = time.monotonic()
    stats: Counter = Counter()
    delayed: list[tuple[float, bytes, bytes]] = []  # (release_wall, key, payload)
    last_log = time.monotonic()
    base_offset = 0.0
    last_offset = 0.0

    log(msg="producer started", topic=TOPIC, speed=REPLAY_SPEED, multiplier=LOAD_MULTIPLIER, sites=SITES,
        malformed_rate=MALFORMED_RATE, late_rate=LATE_RATE, max_events=MAX_EVENTS,
        schema_registry=bool(SCHEMA_REGISTRY_URL), schema_versions=SCHEMA_VERSIONS, schema_ids=writers.ids)

    recording_index = {name.replace(".csv", ""): i for i, name in enumerate(NURSE_FILES)}
    zf = zipfile.ZipFile(ZIP_PATH)
    while True:
        for offset, _, ev in merged_stream(zf, base_offset):
            last_offset = offset
            # Pace: wait until this event is due in (scaled) wall-clock time.
            while True:
                due = (time.monotonic() - wall_start) * REPLAY_SPEED
                if offset <= due:
                    break
                time.sleep(min(0.05, (offset - due) / REPLAY_SPEED))

            ev.offset_s = offset
            now = time.monotonic()
            while delayed and delayed[0][0] <= now:
                _, key, payload = heapq.heappop(delayed)
                producer.send(TOPIC, key, payload)
                stats["late_sent"] += 1

            for k in range(LOAD_MULTIPLIER):
                nurse_id = ev.nurse_id if LOAD_MULTIPLIER == 1 else f"{ev.nurse_id}-{k:02d}"
                record = ev.to_record(run_start, nurse_id,
                                      site_for(SITES, recording_index[ev.nurse_id], k, LOAD_MULTIPLIER))
                record["battery_level"] = battery_level(offset)
                version = site_for(SCHEMA_VERSIONS, recording_index[ev.nurse_id], k, LOAD_MULTIPLIER)
                key = nurse_id.encode()
                roll = rng.random()
                if roll < MALFORMED_RATE:
                    kind = rng.choice(MALFORMED_KINDS)
                    producer.send(TOPIC, key, writers.encode(
                        version, lambda sc, rec=record, k=kind: make_malformed(rec, sc, k, rng)))
                    stats[f"malformed_{kind}"] += 1
                    continue
                payload = writers.encode(version, lambda sc, rec=record: encode_avro(rec, sc))
                if roll < MALFORMED_RATE + LATE_RATE:
                    heapq.heappush(delayed, (now + LATE_DELAY_S, key, payload))
                    stats["late_held"] += 1
                else:
                    producer.send(TOPIC, key, payload)
                stats["valid"] += 1

            if MAX_EVENTS and stats["valid"] >= MAX_EVENTS:
                break
            if now - last_log >= 10:
                log(msg="progress", event_time_offset_s=round(offset, 1), send_errors=producer.errors, **stats)
                last_log = now

        if MAX_EVENTS and stats["valid"] >= MAX_EVENTS:
            break
        if not LOOP:
            break
        base_offset = last_offset + SAMPLE_INTERVAL_S
        log(msg="recordings exhausted, looping", **stats)

    # Release anything still held back, then flush.
    for _, key, payload in sorted(delayed):
        producer.send(TOPIC, key, payload)
        stats["late_sent"] += 1
    producer.flush()
    log(msg="producer finished", send_errors=producer.errors, **stats)
    # Stay alive so `docker compose up` does not restart a bounded run.
    while MAX_EVENTS:
        time.sleep(3600)


if __name__ == "__main__":
    main()
