"""Backfill: which windows, which events, the InfluxDB line, and that a second run writes nothing."""
import base64
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import backfill as bf  # noqa: E402
from replay import encode_avro, load_schema  # noqa: E402
from schema_registry import SensorDecoder, schema_path  # noqa: E402
from stress_ml.features import FEATURE_NAMES, window_features  # noqa: E402

SCHEMAS = os.path.join(ROOT, "schemas")
V3 = load_schema(schema_path(3, SCHEMAS))
W = 30
WS = 1_700_000_010_000 // 30_000 * 30_000  # an aligned window start


def ts(ms):
    from datetime import datetime, timezone
    d = datetime.fromtimestamp(ms / 1000, timezone.utc)
    return d.strftime("%Y-%m-%d %H:%M:%S.") + f"{ms % 1000:03d}"


def rec(nurse="6D", site="ward-a", t=WS + 1000, hr=80.0, battery=None):
    return {"X": 1.0, "Y": 2.0, "Z": 3.0, "EDA": 0.5, "HR": hr, "TEMP": 33.0, "id": nurse,
            "datetime": ts(t), "site": site, "battery_level": battery}


def msg(r):
    return encode_avro(r, V3)


DECODER = SensorDecoder(None, SCHEMAS)


def test_targets_come_from_late_events_failed_predictions_and_unreadable_events():
    late = [{"reason": "late_event", "nurseId": "6D", "site": "ward-a", "eventTimeMs": WS + 29_999}]
    dlq = [{"reason": "prediction_failed", "nurseId": "BG", "site": "ward-b", "eventTimeMs": WS},
           {"reason": "schema_registry_unavailable", "payload": base64.b64encode(msg(rec("XY"))).decode()},
           {"reason": "schema_registry_unavailable", "payload": base64.b64encode(b"\x00junk").decode()},
           {"reason": "corrupt_avro", "payload": "AA=="},
           {"reason": "late_event", "nurseId": None, "eventTimeMs": 1}]
    targets, skipped = bf.targets_from_records(late, dlq, DECODER, W)
    assert targets == {("ward-a", "6D", WS): {"late_event"}, ("ward-b", "BG", WS): {"prediction_failed"},
                       ("ward-a", "XY", WS): {"schema_registry_unavailable"}}
    assert skipped == {"corrupt_avro": 1, "schema_registry_unavailable_still_unreadable": 1,
                       "late_event_without_key": 1}
    only_late, _ = bf.targets_from_records(late, dlq, DECODER, W, reasons=["late_event"])
    assert list(only_late) == [("ward-a", "6D", WS)]


def test_group_events_keeps_valid_events_of_target_windows_once():
    targets = {("ward-a", "6D", WS): {"late_event"}}
    msgs = [(0, 1, b"6D", msg(rec(t=WS + 10))),
            (0, 1, b"6D", msg(rec(t=WS + 10))),            # same offset again: counted once
            (1, 7, b"6D", msg(rec(t=WS + 20, hr=999.0))),  # invalid (out of range)
            (1, 8, b"6D", msg(rec(t=WS + 30_000))),        # next window
            (1, 9, b"6D", msg(rec(site="ward-b"))),        # other site
            (2, 3, b"BG", msg(rec(nurse="BG"))),           # other nurse: skipped by key, not decoded
            (2, 4, None, msg(rec(t=WS + 40)))]             # no key: decoded
    events, decoded = bf.group_events(msgs, DECODER, targets, W)
    assert [e["datetime"] for e in events[("ward-a", "6D", WS)]] == [ts(WS + 10), ts(WS + 40)]
    assert decoded == 5


def test_line_matches_the_flink_point_identity_and_fields():
    evs = [rec(battery=60.0), rec(t=WS + 2000, battery=55.5)]
    f = window_features(evs)
    pred = {"stress_level": 2, "probabilities": {"no_stress": 0.1, "moderate_stress": 0.2, "high_stress": 0.7},
            "model_version": "lgbm-v1"}
    ln = bf.line(("ward a", "6D", WS), W, 2, f, pred, bf.battery_min(evs))
    assert ln.startswith("stress_predictions,id=6D,site=ward\\ a stress_level=2i,p_0=0.1,p_1=0.2,p_2=0.7,"
                         "n_events=2i,window_seconds=30i,")
    assert all(f",{n}=" in ln for n in FEATURE_NAMES)
    assert ",battery_min=55.5," in ln and ',model_version="lgbm-v1",backfilled=true ' in ln
    assert ln.endswith(f" {WS}")
    assert "battery_min" not in bf.line(("a", "6D", WS), W, 2, f, pred, bf.battery_min([rec()]))


def test_needs_write():
    assert bf.needs_write(None, 5, "v") == "missing"
    assert bf.needs_write({"n_events": 4, "model_version": "v"}, 5, "v") == "incomplete"
    assert bf.needs_write({"n_events": 5, "model_version": "old"}, 5, "v") == "other_model"
    assert bf.needs_write({"n_events": 5, "model_version": "v"}, 5, "v") is None


def test_second_run_writes_nothing(monkeypatch):
    on_time = [(0, i, b"6D", msg(rec(t=WS + i * 31))) for i in range(10)]
    late_msg = (0, 10, b"6D", msg(rec(t=WS + 29_000, hr=120.0)))
    store = {("ward-a", "6D", WS): {"n_events": 10, "model_version": "v1"}}   # Flink's point, without the late one
    written = []

    def fake_http(url, data=None, headers=None, method=None, timeout=10):
        assert url.endswith("/v1/model")
        return 200, b'{"window_seconds": 30, "model_version": "v1"}'

    def fake_write(url, lines):
        written.append(lines)
        for ln in lines:
            n = int(ln.split("n_events=")[1].split("i")[0])
            store[("ward-a", "6D", WS)] = {"n_events": n, "model_version": "v1", "backfilled": True}

    monkeypatch.setattr(bf, "_http", fake_http)
    monkeypatch.setattr(bf, "SensorDecoder", lambda url: DECODER)
    monkeypatch.setattr(bf, "read_json_topic", lambda topic, since, b: [
        {"reason": "late_event", "nurseId": "6D", "site": "ward-a", "eventTimeMs": WS + 29_000}]
        if topic == "stress-late-events" else [])
    monkeypatch.setattr(bf, "read_source", lambda topic, b: iter(on_time + [late_msg]))
    monkeypatch.setattr(bf, "existing_points", lambda url, keys: {k: v for k, v in store.items() if k in keys})
    monkeypatch.setattr(bf, "predict", lambda *a: {"stress_level": 1, "model_version": "v1", "probabilities": {
        "no_stress": 0.2, "moderate_stress": 0.6, "high_stress": 0.2}})
    monkeypatch.setattr(bf, "write_lines", fake_write)

    first = bf.run()
    assert first["outcome"] == {"written_incomplete": 1} and first["windows"][0]["n_events_after"] == 11
    assert first["windows"][0]["n_events_before"] == 10
    second = bf.run()
    assert second["outcome"] == {"unchanged": 1} and second["windows_written"] == 0
    assert len(written) == 1
    dry = bf.run(dry_run=True)
    assert dry["outcome"] == {"unchanged": 1}
