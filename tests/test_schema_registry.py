"""Schema Registry client, schema history and wire format, against an in-memory fake registry."""
import json
import os
import struct
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "data"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import register_schemas  # noqa: E402
from replay import battery_level, encode_avro, load_schema  # noqa: E402
from schema_registry import (  # noqa: E402
    CURRENT_VERSION,
    SUBJECT,
    RegistryError,
    SchemaRegistry,
    frame,
    schema_path,
    schema_text,
    unframe,
)

SCHEMAS = os.path.join(ROOT, "schemas")


def fields(v):
    return json.loads(schema_text(v, SCHEMAS))["fields"]


class FakeRegistry(BaseHTTPRequestHandler):
    """Just the endpoints we use. BACKWARD here: the new schema keeps every old field with the
    same type, and any added field has a default (what the real registry enforces for us)."""
    schemas, versions, config = [], {}, {}

    def log_message(self, *a):
        pass

    def _send(self, status, body):
        b = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def _body(self):
        return json.loads(self.rfile.read(int(self.headers["Content-Length"])))

    @classmethod
    def backward_ok(cls, new, old):
        nf = {f["name"]: f for f in json.loads(new)["fields"]}
        of = {f["name"]: f for f in json.loads(old)["fields"]}
        return all(n in nf and nf[n]["type"] == f["type"] for n, f in of.items()) and all(
            "default" in f for n, f in nf.items() if n not in of)

    def do_GET(self):
        p = self.path
        if p == "/subjects":
            return self._send(200, list(self.versions))
        if p.startswith("/config/"):
            return self._send(200, {"compatibilityLevel": self.config.get(p.split("/")[2], "BACKWARD")})
        if p.startswith("/schemas/ids/"):
            i = int(p.split("/")[3])
            return self._send(200, {"schema": self.schemas[i - 1]}) if 0 < i <= len(self.schemas) else \
                self._send(404, {"error_code": 40403})
        if p.endswith("/versions"):
            return self._send(200, list(range(1, len(self.versions.get(p.split("/")[2], [])) + 1)))
        self._send(404, {})

    def do_PUT(self):
        self.config[self.path.split("/")[2]] = self._body()["compatibility"]
        self._send(200, {})

    def do_POST(self):
        parts, schema = self.path.split("/"), self._body()["schema"]
        sid = self.schemas.index(schema) + 1 if schema in self.schemas else None
        if parts[1] == "compatibility":
            vs = self.versions.get(parts[3], [])
            ok = not vs or self.backward_ok(schema, self.schemas[vs[-1] - 1])
            return self._send(200, {"is_compatible": ok})
        subject = parts[2]
        if len(parts) == 3:  # lookup
            return self._send(200, {"id": sid}) if sid and sid in self.versions.get(subject, []) else \
                self._send(404, {"error_code": 40403})
        vs = self.versions.setdefault(subject, [])
        if sid and sid in vs:
            return self._send(200, {"id": sid})
        if vs and not self.backward_ok(schema, self.schemas[vs[-1] - 1]):
            return self._send(409, {"error_code": 409, "message": "incompatible"})
        self.schemas.append(schema)
        vs.append(len(self.schemas))
        self._send(200, {"id": len(self.schemas)})


@pytest.fixture()
def registry():
    FakeRegistry.schemas, FakeRegistry.versions, FakeRegistry.config = [], {}, {}
    server = HTTPServer(("127.0.0.1", 0), FakeRegistry)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


def test_each_schema_version_only_adds_optional_fields_at_the_end():
    assert CURRENT_VERSION == 3
    for v in range(2, CURRENT_VERSION + 1):
        old, new = fields(v - 1), fields(v)
        assert new[:len(old)] == old
        for f in new[len(old):]:
            assert f["type"][0] == "null" and f["default"] is None
    assert [f["name"] for f in fields(3)[-2:]] == ["site", "battery_level"]
    assert schema_path(3, SCHEMAS).endswith("schemas/sensor_event.avsc")


def test_wire_format_round_trip():
    assert frame(3, b"abc") == b"\x00\x00\x00\x00\x03abc"
    assert unframe(frame(70000, b"xyz")) == (70000, b"xyz")
    assert unframe(b"\x02abc") == (None, b"\x02abc")
    assert unframe(b"\x00ab") == (None, b"\x00ab")  # too short to be framed


def test_register_all_versions_in_order_with_backward(registry):
    assert register_schemas.main.__module__ == "register_schemas"
    register_schemas.URL, register_schemas.SCHEMAS = registry, SCHEMAS
    assert register_schemas.main() == 0
    reg = SchemaRegistry(registry)
    assert reg.compatibility(SUBJECT) == "BACKWARD"
    assert reg.versions(SUBJECT) == [1, 2, 3]
    assert register_schemas.main() == 0 and reg.versions(SUBJECT) == [1, 2, 3]  # idempotent
    assert reg.lookup(SUBJECT, schema_text(2, SCHEMAS)) == 2


def test_incompatible_change_is_refused(registry):
    reg = SchemaRegistry(registry)
    reg.register(SUBJECT, schema_text(3, SCHEMAS))
    s = json.loads(schema_text(3, SCHEMAS))
    s["fields"].append({"name": "ward", "type": "string"})  # required, no default
    assert reg.is_compatible(SUBJECT, json.dumps(s)) is False
    with pytest.raises(RegistryError) as e:
        reg.register(SUBJECT, json.dumps(s))
    assert e.value.status == 409
    with pytest.raises(RegistryError) as e:
        reg.lookup(SUBJECT, json.dumps(s))
    assert e.value.status == 404


def test_producer_writes_framed_v2_and_v3_that_the_scripts_decode(registry, monkeypatch):
    register_schemas.URL, register_schemas.SCHEMAS = registry, SCHEMAS
    register_schemas.main()
    import producer
    from common import SensorDecoder
    w = producer.Writers(os.path.join(SCHEMAS, "sensor_event.avsc"), registry, [2, 3])
    assert w.ids == {2: 2, 3: 3}
    rec = {"X": 1.0, "Y": 2.0, "Z": 3.0, "EDA": 0.5, "HR": 80.0, "TEMP": 33.0, "id": "6D",
           "datetime": "2026-12-22 08:00:00.000", "site": "ward-a", "battery_level": 87.5}
    b2 = w.encode(2, lambda sc: encode_avro(rec, sc))
    b3 = w.encode(3, lambda sc: encode_avro(rec, sc))
    assert unframe(b2)[0] == 2 and unframe(b3)[0] == 3
    assert unframe(b3)[1] == unframe(b2)[1] + b"\x02" + struct.pack("<f", 87.5)
    d = SensorDecoder(registry)
    assert d.decode(b3)["battery_level"] == 87.5
    assert d.decode(b2)["battery_level"] is None and d.decode(b2)["site"] == "ward-a"
    plain_v1 = encode_avro({**rec, "X": None}, load_schema(schema_path(1, SCHEMAS)))
    assert plain_v1[0] == 0 and d.decode(plain_v1)["X"] is None  # plain record starting with 0
    assert d.decode(frame(99, b"\x02")) is None


def test_versions_other_than_current_need_a_registry():
    import producer
    with pytest.raises(SystemExit):
        producer.Writers(os.path.join(SCHEMAS, "sensor_event.avsc"), "", [2, 3])
    w = producer.Writers(os.path.join(SCHEMAS, "sensor_event.avsc"), "", [CURRENT_VERSION])
    assert w.encode(3, lambda sc: b"payload") == b"payload"  # unframed


def test_battery_drains_ten_percent_an_hour_and_stops_at_five():
    assert battery_level(0) == 100.0
    assert battery_level(3600) == 90.0
    assert battery_level(10 * 3600) == 5.0


def test_decoder_without_a_registry_reads_plain_avro_of_every_version_and_rejects_framed():
    from schema_registry import SensorDecoder
    d = SensorDecoder(None, SCHEMAS)
    rec = {"X": 1.0, "Y": 2.0, "Z": 3.0, "EDA": 0.5, "HR": 80.0, "TEMP": 33.0, "id": "6D",
           "datetime": "2026-12-22 08:00:00.000", "site": "ward-a", "battery_level": 50.0}
    for v in range(1, CURRENT_VERSION + 1):
        got = d.decode(encode_avro(rec, load_schema(schema_path(v, SCHEMAS))))
        assert got["HR"] == 80.0 and set(got) == {f["name"] for f in fields(CURRENT_VERSION)}
    assert d.decode(frame(3, encode_avro(rec, load_schema(schema_path(3, SCHEMAS))))) is None
