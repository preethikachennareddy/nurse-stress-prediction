"""
Schema evolution test against the running stack (CI runs it with PRODUCER_SCHEMA_VERSIONS=2,3).

    PRODUCER_SCHEMA_VERSIONS=2,3 docker compose up -d && python scripts/schema_evolution_test.py

Checks:
  1. The registry holds every schema version in order (v1 .. current, identical to the files
     in schemas/), under stress-topic-value with compatibility BACKWARD.
  2. BACKWARD is enforced: a change that adds a required field is refused (409), one that
     adds an optional field is accepted (checked, not registered).
  3. Two producers on different versions at once: Flink decodes both (events counted per
     writer schema), and the field added in v3 (battery_level) reaches InfluxDB as
     battery_min only for the nurse whose producer writes v3.
  4. A framed message with an id the registry does not know, and a framed message whose
     payload is cut short, go to the dead-letter topic; the job does not restart.
Writes reports/schema_evolution.json.
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import (KAFKA, PROMETHEUS, ROOT, SCHEMA_REGISTRY, dlq_since, fail, get_json, influx, log,  # noqa: E402
                    prom, prom_vector, run_source, running_job, wait_for)
from schema_registry import (CURRENT_VERSION, SUBJECT, RegistryError, SchemaRegistry, frame,  # noqa: E402
                             schema_text)

SCHEMAS = os.path.join(ROOT, "schemas")
OUT = os.path.join(ROOT, "reports", "schema_evolution.json")
VERSIONS = [int(v) for v in os.environ.get("PRODUCER_SCHEMA_VERSIONS", "2,3").split(",")]
NURSES = {"6D": VERSIONS[0 % len(VERSIONS)], "BG": VERSIONS[1 % len(VERSIONS)]}  # recording order


def decoded_by_schema():
    return prom_vector('sum by (writer_schema) ({__name__=~".*stressEventsDecoded", writer_schema!=""})',
                       "writer_schema") or {}


def battery_windows(nurse):
    rows = influx(f'SELECT count("battery_min") FROM stress_predictions WHERE "id" = \'{nurse}\'')
    return int(rows[0]["count"]) if rows else 0


def main():
    reg = SchemaRegistry(SCHEMA_REGISTRY)
    wait_for("schema registry", lambda: reg.versions(SUBJECT), 120)

    # 1. History in the registry
    versions = reg.versions(SUBJECT)
    if versions != list(range(1, CURRENT_VERSION + 1)):
        fail(f"{SUBJECT} versions {versions}, expected 1..{CURRENT_VERSION}")
    for v in versions:
        got = json.loads(reg.version(SUBJECT, v)["schema"])
        if got != json.loads(schema_text(v, SCHEMAS)):
            fail(f"registry version {v} differs from schemas/ (v{v})")
    if reg.compatibility(SUBJECT) != "BACKWARD":
        fail(f"compatibility is {reg.compatibility(SUBJECT)}")
    log(f"registry OK: {SUBJECT} versions {versions}, BACKWARD, identical to schemas/")

    # 2. BACKWARD enforced
    base = json.loads(schema_text(CURRENT_VERSION, SCHEMAS))
    required = {**base, "fields": base["fields"] + [{"name": "ward_code", "type": "string"}]}
    optional = {**base, "fields": base["fields"] + [{"name": "ward_code", "type": ["null", "string"],
                                                      "default": None}]}
    if reg.is_compatible(SUBJECT, json.dumps(required)):
        fail("a required new field was accepted as BACKWARD compatible")
    try:
        reg.register(SUBJECT, json.dumps(required))
        fail("the registry registered an incompatible schema")
    except RegistryError as e:
        if e.status != 409:
            fail(f"expected 409 for an incompatible schema, got {e.status}")
        refusal = e.body.get("message", "")[:200]
    if not reg.is_compatible(SUBJECT, json.dumps(optional)):
        fail("an optional new field was refused")
    log("BACKWARD enforced: required field refused (409), optional field accepted")

    # 3. Old and new producers side by side
    want = {f"v{v}" for v in set(NURSES.values())}
    decoded = wait_for(f"events decoded from writer schemas {sorted(want)}",
                       lambda: (lambda d: d if want <= {k for k, n in d.items() if n > 0} else None)(
                           decoded_by_schema()), 180)
    log(f"decoded by writer schema: {decoded}")
    for nurse, v in NURSES.items():
        if v >= 3:
            wait_for(f"battery_min for {nurse} (writes v{v})", lambda: battery_windows(nurse) > 0, 180)
    battery = {n: battery_windows(n) for n in NURSES}
    for nurse, v in NURSES.items():
        if v < 3 and battery[nurse]:
            fail(f"{nurse} writes v{v} (no battery_level) but has battery_min in {battery[nurse]} windows")
    log(f"windows with battery_min: {battery}")

    # 4. Unknown id and truncated framed payload -> DLQ, no restart
    job = running_job() or fail("no running Flink job")
    restarts0 = prom("max(flink_jobmanager_job_numRestarts)") or 0
    from kafka import KafkaProducer
    t0 = time.time() * 1000
    p = KafkaProducer(bootstrap_servers=KAFKA)
    current_id = reg.lookup(SUBJECT, schema_text(CURRENT_VERSION, SCHEMAS))
    p.send("stress-topic", key=b"ZZ", value=frame(987654, b"\x02\x00\x00\x80?"))
    p.send("stress-topic", key=b"ZZ", value=frame(current_id, b"\x02\x00"))
    p.flush()
    p.close()
    unknown = wait_for("unknown schema id dead-lettered", lambda: dlq_since(t0, "unknown_schema"), 60)
    corrupt = wait_for("truncated framed record dead-lettered",
                       lambda: [d for d in dlq_since(t0, "corrupt_avro") if "schema v" in (d.get("detail") or "")], 60)
    after = running_job()
    if not after or after["jid"] != job["jid"] or (prom("max(flink_jobmanager_job_numRestarts)") or 0) != restarts0:
        fail("the job restarted on a bad framed message")
    log(f"DLQ: {unknown[0]['detail']} | {corrupt[0]['detail']}")

    result = {
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": run_source(),
        "subject": SUBJECT,
        "registry_versions": versions,
        "compatibility": "BACKWARD",
        "incompatible_change_refused": True,
        "refusal_message": refusal,
        "producer_schema_by_nurse": {n: f"v{v}" for n, v in NURSES.items()},
        "events_decoded_by_writer_schema": decoded,
        "windows_with_battery_min": battery,
        "unknown_schema_dead_lettered": len(unknown),
        "truncated_framed_dead_lettered": len(corrupt),
        "job_restarted": False,
        "passed": True,
        "note": "battery_level is simulated by the producer (the dataset has no battery readings).",
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(result, f, indent=2)
    log(json.dumps(result, indent=2))
    log("SCHEMA EVOLUTION TEST PASSED")


if __name__ == "__main__":
    main()
