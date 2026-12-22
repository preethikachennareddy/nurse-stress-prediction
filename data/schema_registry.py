"""Minimal Confluent Schema Registry client (REST, standard library only) and wire format.

Wire format (Confluent): magic byte 0, 4-byte big-endian schema id, Avro binary.
The registry assigns the ids; subject ``stress-topic-value`` holds every version of
schemas/sensor_event.avsc, with compatibility BACKWARD: a new schema must be able to read
data written with the previous one, so consumers can upgrade first.
"""
from __future__ import annotations

import io
import json
import os
import struct
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

Json = Dict[str, Any]

MAGIC = 0
SUBJECT = "stress-topic-value"
CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"
HERE = os.path.dirname(os.path.abspath(__file__))

# Schema versions in the order they were released. The registry's subject versions follow
# this order (data/register_schemas.py registers them oldest first).
CURRENT_VERSION = 3


def schema_path(version: int, schemas_dir: str) -> str:
    if version == CURRENT_VERSION:
        return os.path.join(schemas_dir, "sensor_event.avsc")
    return os.path.join(schemas_dir, "history", f"sensor_event.v{version}.avsc")


def schema_text(version: int, schemas_dir: str) -> str:
    with open(schema_path(version, schemas_dir), encoding="utf-8") as fh:
        return json.dumps(json.load(fh), separators=(",", ":"))


class RegistryError(Exception):
    def __init__(self, status: int, body: Json):
        super().__init__(f"HTTP {status}: {body}")
        self.status = status
        self.body = body


class SchemaRegistry:
    def __init__(self, url: str, timeout: float = 5.0):
        self.url = url.rstrip("/")
        self.timeout = timeout
        self._by_id: Dict[int, str] = {}

    def _req(self, method: str, path: str, body: Optional[Json] = None) -> Any:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.url + path, data=data, method=method,
                                     headers={"Content-Type": CONTENT_TYPE, "Accept": CONTENT_TYPE})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            try:
                payload = json.loads(e.read() or b"{}")
            except ValueError:
                payload = {}
            raise RegistryError(e.code, payload) from None

    def set_compatibility(self, subject: str, level: str) -> None:
        self._req("PUT", f"/config/{subject}", {"compatibility": level})

    def compatibility(self, subject: str) -> str:
        return str(self._req("GET", f"/config/{subject}")["compatibilityLevel"])

    def register(self, subject: str, schema: str) -> int:
        """New version (or the existing id if this exact schema is registered already)."""
        return int(self._req("POST", f"/subjects/{subject}/versions", {"schema": schema})["id"])

    def lookup(self, subject: str, schema: str) -> int:
        """Id of a schema already registered under subject; RegistryError 404 if it is not."""
        return int(self._req("POST", f"/subjects/{subject}", {"schema": schema})["id"])

    def is_compatible(self, subject: str, schema: str) -> bool:
        return bool(self._req("POST", f"/compatibility/subjects/{subject}/versions/latest",
                              {"schema": schema})["is_compatible"])

    def versions(self, subject: str) -> List[int]:
        return [int(v) for v in self._req("GET", f"/subjects/{subject}/versions")]

    def version(self, subject: str, version: int) -> Json:
        out: Json = self._req("GET", f"/subjects/{subject}/versions/{version}")
        return out

    def schema_by_id(self, schema_id: int) -> str:
        if schema_id not in self._by_id:
            self._by_id[schema_id] = str(self._req("GET", f"/schemas/ids/{schema_id}")["schema"])
        return self._by_id[schema_id]


def frame(schema_id: int, payload: bytes) -> bytes:
    return struct.pack(">bI", MAGIC, schema_id) + payload


def unframe(message: bytes) -> Tuple[Optional[int], bytes]:
    """(schema id, Avro payload) for a framed message, (None, message) otherwise."""
    if message and len(message) >= 5 and message[0] == MAGIC:
        sid: int = struct.unpack(">I", message[1:5])[0]
        return sid, message[5:]
    return None, message


class SensorDecoder:
    """Decodes stress-topic messages the way the Flink deserializer does: Confluent-framed
    (writer schema from the registry, resolved to the current schema) or plain Avro with the
    current or an older schema. Returns the record dict, or None if no path reads every byte.
    Needs the `avro` package (imported here, so the producer does not need it)."""

    def __init__(self, registry_url: Optional[str], schemas_dir: str):
        import avro.io
        import avro.schema
        self._avro = avro
        def parse(v: int) -> Any:
            return avro.schema.parse(schema_text(v, schemas_dir))

        self.current = parse(CURRENT_VERSION)
        self.plain = [avro.io.DatumReader(self.current)] + [
            avro.io.DatumReader(parse(v), self.current) for v in range(CURRENT_VERSION - 1, 0, -1)]
        self.registry = SchemaRegistry(registry_url) if registry_url else None
        self.framed: Dict[int, Any] = {}

    def _read(self, reader: Any, payload: bytes) -> Optional[Json]:
        buf = io.BytesIO(payload)
        rec = reader.read(self._avro.io.BinaryDecoder(buf))
        return rec if buf.tell() == len(payload) else None

    def decode(self, message: bytes) -> Optional[Json]:
        sid, payload = unframe(message)
        if sid is not None and self.registry is not None:
            try:
                if sid not in self.framed:
                    writer = self._avro.schema.parse(self.registry.schema_by_id(sid))
                    self.framed[sid] = self._avro.io.DatumReader(writer, self.current)
                rec = self._read(self.framed[sid], payload)
                if rec is not None:
                    return rec
            except Exception:  # unknown id or not decodable: try as plain Avro, like Flink
                pass
        for reader in self.plain:
            try:
                rec = self._read(reader, message)
                if rec is not None:
                    return rec
            except Exception:
                continue
        return None
