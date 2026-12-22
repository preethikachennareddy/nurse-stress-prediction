"""
Backfill end to end, against the running stack (CI runs it last, after the runbook drills).

    python scripts/backfill_test.py

1. Writes on-time events for a test nurse (LT) at the stream's current event time, so the
   watermark does not move, and waits for Flink to score that window.
2. Once the window can no longer be re-fired (watermark past end + allowed lateness), sends
   more events for it: they go to stress-late-events and the stored point misses them.
3. Runs the backfill over everything still in Kafka: the LT window is rewritten with every
   event, its features equal stress_ml.features on all of them, its score equals the API's for
   those features, and there is still one point for it. Windows the API-down drill sent to the
   DLQ as prediction_failed now have points.
4. Runs the backfill again: nothing is written, and the stored points do not change.
Writes reports/backfill.json.
"""
from __future__ import annotations

import io
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import backfill as bf  # noqa: E402
from common import (  # noqa: E402
    API,
    API_KEY,
    KAFKA,
    ROOT,
    SCHEMA_REGISTRY,
    SensorDecoder,
    fail,
    get_json,
    influx,
    log,
    parse_ts,
    run_source,
    running_job,
    wait_for,
)
from schema_registry import CURRENT_VERSION, SUBJECT, SchemaRegistry, frame, schema_text  # noqa: E402
from stress_ml.features import FEATURE_NAMES, window_features  # noqa: E402

NURSE, SITE = "LT", "ward-a"
TICK = "TK"  # drives event time when the replay producer is stopped (CI: the recovery test stops it)
N_ON_TIME, N_LATE = 40, 20
OUT = os.path.join(ROOT, "reports", "backfill.json")


def fmt_ts(ms):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.") + f"{ms % 1000:03d}"


class Writer:
    """Framed v-current records, the way the producer writes them."""

    def __init__(self):
        import avro.io
        import avro.schema
        from kafka import KafkaProducer
        self.avro = avro
        text = schema_text(CURRENT_VERSION, os.path.join(ROOT, "schemas"))
        self.schema = avro.schema.parse(text)
        self.schema_id = SchemaRegistry(SCHEMA_REGISTRY).lookup(SUBJECT, text)
        self.producer = KafkaProducer(bootstrap_servers=KAFKA, acks="all")

    def send(self, rec, key=None):
        buf = io.BytesIO()
        self.avro.io.DatumWriter(self.schema).write(rec, self.avro.io.BinaryEncoder(buf))
        self.producer.send("stress-topic", key=(key or rec["id"]).encode(), value=frame(self.schema_id, buf.getvalue()))

    def flush(self):
        self.producer.flush()


def event(t_ms, hr, nurse=NURSE):
    return {"X": 1.0, "Y": 2.0, "Z": 60.0, "EDA": 0.8, "HR": hr, "TEMP": 33.0, "id": nurse,
            "datetime": fmt_ts(t_ms), "site": SITE, "battery_level": 70.0}


class Clock:
    """Moves the watermark past t when the replay is not running. Tick events use the Kafka key
    of the test nurse, so they land in its partition; the other partitions are idle by then
    (Flink idleness 30 s) and the watermark follows this one. Ticks are their own nurse (TK)."""

    def __init__(self, writer, driving):
        self.w, self.driving = writer, driving

    def past(self, t_ms, then, what, timeout_s):
        if not self.driving:
            return wait_for(what, then, timeout_s)
        deadline, step = time.time() + timeout_s, 0
        while time.time() < deadline:
            self.w.send(event(t_ms + 6000 + step * 1000, 75.0, TICK), key=NURSE)  # watermark = max - 5 s
            self.w.flush()
            step += 1
            v = then()
            if v:
                log(f"ok: {what}")
                return v
            time.sleep(3)
        fail(f"timed out after {timeout_s}s waiting for {what}")


def stream_max_event_time():
    """Largest event time among the last records of every stress-topic partition."""
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False)
    parts = [TopicPartition("stress-topic", p) for p in sorted(c.partitions_for_topic("stress-topic"))]
    c.assign(parts)
    end = c.end_offsets(parts)
    for tp in parts:
        c.seek(tp, max(end[tp] - 50, 0))
    dec, best = SensorDecoder(SCHEMA_REGISTRY), 0
    deadline = time.time() + 15
    while time.time() < deadline and any(c.position(tp) < end[tp] for tp in parts):
        for msgs in c.poll(timeout_ms=1000).values():
            for m in msgs:
                rec = dec.decode(m.value)
                if rec and rec.get("datetime"):
                    try:
                        best = max(best, parse_ts(rec["datetime"]))
                    except ValueError:
                        pass
    c.close()
    return best


def point(ws):
    rows = influx(f'SELECT * FROM stress_predictions WHERE "id" = \'{NURSE}\' AND time = {ws}ms')
    return rows[0] if rows else None


def max_window():
    """Start of the newest window Flink has scored for the replay nurses."""
    rows = influx(f'SELECT last("n_events") FROM stress_predictions WHERE "id" != \'{NURSE}\'')
    return int(rows[0]["time"]) if rows else 0


def main():
    job = running_job() or fail("no running Flink job")
    model = get_json(f"{API}/v1/model")
    window_ms = int(model["window_seconds"]) * 1000

    # 1. on-time events: at the stream's current event time if the replay runs (so the
    #    watermark does not jump), else in a fresh window after everything already sent.
    w = Writer()
    m = stream_max_event_time() or fail("could not read the current event time from stress-topic")
    time.sleep(10)
    m2 = stream_max_event_time()
    driving = m2 <= m  # replay stopped: nothing moves event time but this test
    log("replay producer is " + ("stopped: the test drives event time with TK ticks" if driving else "running"))
    if driving:
        ws = bf.window_start(m2, window_ms // 1000) + window_ms
        first, last = ws + 1000, ws + 4000
    else:
        ws = bf.window_start(m2, window_ms // 1000)
        first, last = max(ws, m2 - 3000), m2
    on_time = [event(first + (last - first) * i // (N_ON_TIME - 1), 80.0) for i in range(N_ON_TIME)]
    for e in on_time:
        w.send(e)
    w.flush()
    log(f"sent {N_ON_TIME} on-time events for {SITE}/{NURSE}, window {ws} (stream event time {m2})")
    clock = Clock(w, driving)
    stored = clock.past(ws + window_ms, lambda: point(ws), f"Flink scored {NURSE} window {ws}", 180)
    if int(stored["n_events"]) != N_ON_TIME:
        fail(f"Flink stored {stored['n_events']} events for the window, expected {N_ON_TIME}")

    # 2. late events once the window cannot re-fire (watermark > end + 10 s lateness)
    # The newest scored window (TK's, or the replay's) starts at or after ws + window: the
    # watermark is then past ws + 2 * window, beyond the 10 s allowed lateness of window ws.
    clock.past(ws + 2 * window_ms, lambda: max_window() >= ws + window_ms,
               "watermark past window end + allowed lateness", 240)
    t_late = int(time.time() * 1000)
    late = [event(ws + 1000 + i * 500, 150.0) for i in range(N_LATE)]
    for e in late:
        w.send(e)
    w.flush()
    wait_for(f"{N_LATE} late events in stress-late-events",
             lambda: len([d for d in bf.read_json_topic("stress-late-events", t_late)
                          if d.get("nurseId") == NURSE]) >= N_LATE, 120)
    if int(point(ws)["n_events"]) != N_ON_TIME:
        fail("the late events changed the stored window before the backfill")

    # 3. backfill
    failed_windows = {(d.get("site") or "default", d["nurseId"], bf.window_start(int(d["eventTimeMs"]),
                                                                                  window_ms // 1000))
                      for d in bf.read_json_topic("stress-dlq", 0) if d.get("reason") == "prediction_failed"}
    run1 = bf.run(since_ms=0)
    after = point(ws)
    all_events = on_time + late
    want = window_features(all_events)
    if int(after["n_events"]) != N_ON_TIME + N_LATE or after.get("backfilled") is not True:
        fail(f"after backfill: n_events {after['n_events']}, backfilled {after.get('backfilled')}")
    for n in FEATURE_NAMES:
        if abs(float(after[n]) - want[n]) > 1e-6 * max(1.0, abs(want[n])):
            fail(f"{n}: stored {after[n]}, features of all events {want[n]}")
    pred = bf.predict(API, API_KEY, NURSE, SITE, ws, window_ms // 1000, want)
    if int(after["stress_level"]) != int(pred["stress_level"]) or \
            abs(float(after["p_2"]) - pred["probabilities"]["high_stress"]) > 1e-9:
        fail("stored score differs from the API's score for the full window")
    n_points = influx(f'SELECT count("n_events") FROM stress_predictions WHERE "id" = \'{NURSE}\' '
                      f'AND time = {ws}ms')
    if int(n_points[0]["count"]) != 1:
        fail(f"{n_points[0]['count']} points for {NURSE} window {ws}, expected 1 (backfill must replace, not add)")
    filled = [k for k in failed_windows if influx(
        f'SELECT "n_events" FROM stress_predictions WHERE "id" = \'{k[1]}\' AND "site" = \'{k[0]}\' '
        f'AND time = {k[2]}ms')]
    log(f"backfill run 1: {run1['outcome']} in {run1['seconds']} s; {NURSE} window now {after['n_events']} "
        f"events (hr_mean {float(after['hr_mean']):.2f}); {len(filled)}/{len(failed_windows)} "
        f"prediction_failed windows now stored")
    if failed_windows and len(filled) != len(failed_windows):
        missing = sorted(failed_windows - set(filled))[:5]
        fail(f"prediction_failed windows still missing after backfill: {missing}")

    # 4. second run: nothing to do
    snapshot = {k: point(ws)[k] for k in ("n_events", "stress_level", "p_2", "hr_mean")}
    run2 = bf.run(since_ms=0)
    if run2["windows_written"] != 0 or any(k.startswith("written") for k in run2["outcome"]):
        fail(f"second backfill wrote {run2['windows_written']} windows: {run2['outcome']}")
    if {k: point(ws)[k] for k in snapshot} != snapshot:
        fail("second backfill changed the stored point")
    after_job = running_job()
    result = {
        "checked_at": run2["checked_at"],
        "source": run_source(),
        "passed": True,
        "window_seconds": window_ms // 1000,
        "late_window": {"site": SITE, "nurse": NURSE, "window_start_ms": ws, "n_events_flink": N_ON_TIME,
                        "late_events": N_LATE, "n_events_after_backfill": int(after["n_events"]),
                        "hr_mean_flink": float(stored["hr_mean"]), "hr_mean_after": float(after["hr_mean"]),
                        "points_for_window": 1},
        "prediction_failed_windows": len(failed_windows),
        "prediction_failed_windows_filled": len(filled),
        "run1": {k: run1[k] for k in ("windows_targeted", "outcome", "not_replayable", "source_records_decoded",
                                      "late_events_read", "dead_letters_read", "seconds")},
        "run2": {k: run2[k] for k in ("windows_targeted", "outcome", "windows_written", "seconds")},
        "same_job": bool(after_job and after_job["jid"] == job["jid"]),
    }
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2)
        fh.write("\n")
    log(json.dumps(result, indent=2))
    log("BACKFILL TEST PASSED")


if __name__ == "__main__":
    main()
