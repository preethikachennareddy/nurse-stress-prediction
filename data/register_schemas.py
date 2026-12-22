"""Registers every version of the sensor schema, oldest first, under subject
stress-topic-value with compatibility BACKWARD. Runs once at stack start (compose service
register-schemas) before the producer; registering a schema that is already there is a
no-op, so it is safe to run again.

A new schema version goes into schemas/sensor_event.avsc (the old one moves to
schemas/history/) and is registered here. If it is not BACKWARD compatible the registry
refuses it and the stack does not start: fix the schema, not the check.
"""
from __future__ import annotations

import os
import sys
import time

from schema_registry import CURRENT_VERSION, SUBJECT, RegistryError, SchemaRegistry, schema_text

URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
SCHEMAS = os.environ.get("SCHEMAS_DIR", "/schemas")


def main() -> int:
    reg = SchemaRegistry(URL)
    deadline = time.time() + 180
    while True:
        try:
            reg._req("GET", "/subjects")
            break
        except Exception as e:  # registry still starting
            if time.time() > deadline:
                print(f"schema registry not reachable at {URL}: {e}", file=sys.stderr)
                return 1
            time.sleep(2)
    reg.set_compatibility(SUBJECT, "BACKWARD")
    for v in range(1, CURRENT_VERSION + 1):
        try:
            sid = reg.register(SUBJECT, schema_text(v, SCHEMAS))
        except RegistryError as e:
            print(f"schema v{v} refused by the registry ({SUBJECT}, BACKWARD): {e}", file=sys.stderr)
            return 1
        print(f"schema v{v}: registry id {sid}", flush=True)
    print(f"{SUBJECT}: versions {reg.versions(SUBJECT)}, compatibility {reg.compatibility(SUBJECT)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
