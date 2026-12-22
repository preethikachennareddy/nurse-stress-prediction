"""
Backfill: re-score the windows the live pipeline got wrong or never scored, safely re-runnable.

    python scripts/backfill.py                      # everything still in Kafka retention
    python scripts/backfill.py --since-ms 1797930000000 --dry-run

Which windows
    late_event                   stress-late-events: an event came after watermark + allowed
                                 lateness, so the stored window is missing it.
    prediction_failed            stress-dlq: the API was down or refused; no point was written.
    schema_registry_unavailable  stress-dlq: the event could not be decoded at the time.

How
    1. Collect the affected (site, nurse, window start) keys from those records.
    2. Read stress-topic (every retained record of the affected nurses; messages are keyed by
       nurse id, so the others are skipped without decoding) and keep each affected window's
       valid events, decoded and validated exactly like the Flink job (framed or plain Avro,
       EventValidator rules). Each (partition, offset) counts once.
    3. Compute the 16 window features with stress_ml.features.window_features, the reference
       implementation the Flink aggregator is parity-tested against.
    4. Score with POST /v1/predict and write the InfluxDB point with the same identity Flink
       uses (measurement, id and site tags, window start), so it replaces the stored point
       instead of adding one. The point gets backfilled=true and keeps no other marker.

Idempotent: the same Kafka contents give the same points, and a window whose stored point
already has every event (and the same model) is skipped, so a second run writes nothing.
Alerts are not re-evaluated: an alert for a window in the past cannot be acted on.

Writes reports/backfill.json (or --out).
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "ml_model"))

from common import API, API_KEY, INFLUX, KAFKA, ROOT, SCHEMA_REGISTRY, SensorDecoder, log, run_source, validated  # noqa: E402
from stress_ml.features import FEATURE_NAMES, window_features  # noqa: E402

REPLAYABLE = ("late_event", "prediction_failed", "schema_registry_unavailable")
MEASUREMENT = "stress_predictions"
Key = Tuple[str, str, int]  # (site, nurse id, window start ms)


# --------------------------------------------------------------------------- pure parts
def window_start(ts_ms: int, window_s: int) -> int:
    w = window_s * 1000
    return (ts_ms // w) * w


def targets_from_records(late: Iterable[Dict[str, Any]], dlq: Iterable[Dict[str, Any]], decoder: Any,
                         window_s: int, reasons: Iterable[str] = REPLAYABLE
                         ) -> Tuple[Dict[Key, Set[str]], Dict[str, int]]:
    """Affected windows with the reasons that point at them, and counts of dead letters that
    cannot be replayed (bad data: corrupt_avro, out_of_range, ...)."""
    wanted = set(reasons)
    targets: Dict[Key, Set[str]] = defaultdict(set)
    skipped: Dict[str, int] = defaultdict(int)
    for d in list(late) + list(dlq):
        reason = d.get("reason")
        if reason not in wanted:
            skipped[str(reason)] += 1
            continue
        if reason == "schema_registry_unavailable":
            try:
                rec = decoder.decode(base64.b64decode(d.get("payload") or ""))
            except Exception:
                rec = None
            v = validated(rec) if rec else None
            if v is None:
                skipped["schema_registry_unavailable_still_unreadable"] += 1
                continue
            site, nurse, ts = v
            targets[(site, nurse, window_start(ts, window_s))].add(reason)
            continue
        if not d.get("nurseId") or d.get("eventTimeMs") is None:
            skipped[f"{reason}_without_key"] += 1
            continue
        # late_event: the event's time; prediction_failed: the window start (aligned either way).
        ws = window_start(int(d["eventTimeMs"]), window_s)
        targets[(d.get("site") or "default", d["nurseId"], ws)].add(str(reason))
    return dict(targets), dict(skipped)


def group_events(messages: Iterable[Tuple[int, int, Optional[bytes], bytes]], decoder: Any,
                 targets: Dict[Key, Set[str]], window_s: int) -> Tuple[Dict[Key, List[Dict[str, Any]]], int]:
    """Valid events of the target windows from (partition, offset, key, value) records.
    Returns the events per window and how many records were decoded."""
    nurses = {k[1] for k in targets}
    seen: Set[Tuple[int, int]] = set()
    out: Dict[Key, List[Dict[str, Any]]] = defaultdict(list)
    decoded = 0
    for partition, offset, key, value in messages:
        if (partition, offset) in seen:
            continue
        seen.add((partition, offset))
        if key is not None and key.decode(errors="replace") not in nurses:
            continue
        decoded += 1
        rec = decoder.decode(value)
        v = validated(rec) if rec else None
        if v is None:
            continue
        k = (v[0], v[1], window_start(v[2], window_s))
        if k in targets:
            out[k].append(rec)
    return dict(out), decoded


def battery_min(events: List[Dict[str, Any]]) -> Optional[float]:
    vals = [float(e["battery_level"]) for e in events
            if e.get("battery_level") is not None and 0.0 <= float(e["battery_level"]) <= 100.0]
    return min(vals) if vals else None


def _tag(v: str) -> str:
    return v.replace("\\", "\\\\").replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ")


def line(key: Key, window_s: int, n_events: int, features: Dict[str, float], prediction: Dict[str, Any],
         battery: Optional[float]) -> str:
    """InfluxDB line with the identity and fields of InfluxLineProtocol.java (plus backfilled)."""
    site, nurse, ws = key
    probs = prediction["probabilities"]
    p = [probs["no_stress"], probs["moderate_stress"], probs["high_stress"]]
    fields = [f"stress_level={int(prediction['stress_level'])}i"]
    fields += [f"p_{i}={float(v)!r}" for i, v in enumerate(p)]
    fields += [f"n_events={n_events}i", f"window_seconds={window_s}i"]
    fields += [f"{n}={float(features[n])!r}" for n in FEATURE_NAMES]
    if battery is not None:
        fields.append(f"battery_min={battery!r}")
    version = str(prediction["model_version"]).replace("\\", "\\\\").replace('"', '\\"')
    fields += [f'model_version="{version}"', "backfilled=true"]
    return f"{MEASUREMENT},id={_tag(nurse)},site={_tag(site)} {','.join(fields)} {ws}"


def needs_write(existing: Optional[Dict[str, Any]], n_events: int, model_version: str) -> Optional[str]:
    """None if the stored point is already right, else why it is (re)written."""
    if existing is None:
        return "missing"
    if int(existing.get("n_events") or 0) != n_events:
        return "incomplete"
    if existing.get("model_version") != model_version:
        return "other_model"
    return None


# --------------------------------------------------------------------------- I/O
def _http(url: str, data: Optional[bytes] = None, headers: Optional[Dict[str, str]] = None,
          method: Optional[str] = None, timeout: float = 10) -> Tuple[int, bytes]:
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def read_json_topic(topic: str, since_ms: int, bootstrap: str = KAFKA) -> List[Dict[str, Any]]:
    """JSON records written at or after since_ms, up to the end offsets taken now."""
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    parts = [TopicPartition(topic, p) for p in sorted(c.partitions_for_topic(topic) or [])]
    out: List[Dict[str, Any]] = []
    if not parts:
        c.close()
        return out
    c.assign(parts)
    start = c.offsets_for_times({tp: int(since_ms) for tp in parts})
    end = c.end_offsets(parts)
    for tp in parts:
        if start.get(tp) is None:
            continue
        c.seek(tp, start[tp].offset)
        while c.position(tp) < end[tp]:
            for msg in c.poll(timeout_ms=1000, max_records=1000).get(tp, []):
                if msg.offset < end[tp]:
                    out.append(json.loads(msg.value))
    c.close()
    return out


def read_source(topic: str, bootstrap: str = KAFKA) -> Iterable[Tuple[int, int, Optional[bytes], bytes]]:
    """Every retained record of topic, up to the end offsets taken now."""
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False, max_partition_fetch_bytes=4 << 20)
    parts = [TopicPartition(topic, p) for p in sorted(c.partitions_for_topic(topic) or [])]
    c.assign(parts)
    c.seek_to_beginning(*parts)
    end = c.end_offsets(parts)
    try:
        while any(c.position(tp) < end[tp] for tp in parts):
            for tp, msgs in c.poll(timeout_ms=1000, max_records=5000).items():
                for m in msgs:
                    if m.offset < end[tp]:
                        yield m.partition, m.offset, m.key, m.value
    finally:
        c.close()


def existing_points(influx_url: str, keys: Iterable[Key]) -> Dict[Key, Dict[str, Any]]:
    by_series: Dict[Tuple[str, str], List[int]] = defaultdict(list)
    for site, nurse, ws in keys:
        by_series[(site, nurse)].append(ws)
    out: Dict[Key, Dict[str, Any]] = {}
    for (site, nurse), starts in by_series.items():
        q = (f'SELECT "n_events", "model_version", "backfilled" FROM {MEASUREMENT} WHERE "id" = \'{nurse}\' '
             f'AND "site" = \'{site}\' AND time >= {min(starts)}ms AND time <= {max(starts)}ms')
        url = f"{influx_url}/query?" + urllib.parse.urlencode({"db": "flink_sink", "q": q, "epoch": "ms"})
        status, body = _http(url)
        if status != 200:
            raise RuntimeError(f"InfluxDB query failed: HTTP {status} {body[:200]!r}")
        for res in json.loads(body).get("results", []):
            for s in res.get("series", []):
                for v in s["values"]:
                    row = dict(zip(s["columns"], v, strict=True))
                    if int(row["time"]) in starts:
                        out[(site, nurse, int(row["time"]))] = row
    return out


def predict(api: str, key: str, nurse: str, site: str, ws: int, window_s: int,
            features: Dict[str, float]) -> Dict[str, Any]:
    body = json.dumps({"nurse_id": nurse, "window_seconds": window_s, "window_start_ms": ws,
                       "features": features}).encode()
    headers = {"Content-Type": "application/json", "X-Request-ID": f"backfill/{site}/{nurse}/{ws}"}
    if key:
        headers["X-API-Key"] = key
    for attempt in range(5):
        status, out = _http(f"{api}/v1/predict", body, headers, "POST")
        if status == 200:
            result: Dict[str, Any] = json.loads(out)
            return result
        if status in (429, 502, 503, 504):
            time.sleep(min(2 ** attempt, 10))
            continue
        raise RuntimeError(f"POST /v1/predict for {site}/{nurse}/{ws}: HTTP {status} {out[:200]!r}")
    raise RuntimeError(f"POST /v1/predict for {site}/{nurse}/{ws}: gave up after retries")


def write_lines(influx_url: str, lines: List[str]) -> None:
    for i in range(0, len(lines), 500):
        status, body = _http(f"{influx_url}/write?db=flink_sink&precision=ms",
                             "\n".join(lines[i:i + 500]).encode(), method="POST")
        if status != 204:
            raise RuntimeError(f"InfluxDB write failed: HTTP {status} {body[:200]!r}")


# --------------------------------------------------------------------------- run
def run(since_ms: int = 0, reasons: Iterable[str] = REPLAYABLE, dry_run: bool = False,
        api: str = API, api_key: str = API_KEY, influx_url: str = INFLUX, bootstrap: str = KAFKA,
        registry: str = SCHEMA_REGISTRY) -> Dict[str, Any]:
    t0 = time.time()
    status, body = _http(f"{api}/v1/model", headers={"X-API-Key": api_key} if api_key else {})
    if status != 200:
        raise RuntimeError(f"GET /v1/model: HTTP {status}")
    model = json.loads(body)
    window_s = int(model["window_seconds"])
    decoder = SensorDecoder(registry)
    late = read_json_topic("stress-late-events", since_ms, bootstrap)
    dlq = read_json_topic("stress-dlq", since_ms, bootstrap)
    targets, skipped = targets_from_records(late, dlq, decoder, window_s, reasons)
    log(f"{len(late)} late events and {len(dlq)} dead letters since {since_ms}: {len(targets)} windows to check")
    events, decoded = group_events(read_source("stress-topic", bootstrap), decoder, targets, window_s) \
        if targets else ({}, 0)
    stored = existing_points(influx_url, targets) if targets else {}
    outcome: Dict[str, int] = defaultdict(int)
    lines: List[str] = []
    windows: List[Dict[str, Any]] = []
    for key in sorted(targets):
        evs = events.get(key, [])
        if not evs:
            outcome["no_events_in_retention"] += 1
            continue
        features = window_features(evs)
        why = needs_write(stored.get(key), len(evs), model["model_version"])
        if why is None:
            outcome["unchanged"] += 1
            continue
        if dry_run:
            outcome[f"would_write_{why}"] += 1
            continue
        pred = predict(api, api_key, key[1], key[0], key[2], window_s, features)
        lines.append(line(key, window_s, len(evs), features, pred, battery_min(evs)))
        outcome[f"written_{why}"] += 1
        before = stored.get(key) or {}
        windows.append({"site": key[0], "nurse": key[1], "window_start_ms": key[2],
                        "reasons": sorted(targets[key]), "n_events_before": before.get("n_events"),
                        "n_events_after": len(evs), "stress_level": pred["stress_level"]})
    if lines:
        write_lines(influx_url, lines)
    return {
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": run_source(),
        "since_ms": since_ms,
        "dry_run": dry_run,
        "model_version": model["model_version"],
        "window_seconds": window_s,
        "late_events_read": len(late),
        "dead_letters_read": len(dlq),
        "windows_targeted": len(targets),
        "not_replayable": skipped,
        "source_records_decoded": decoded,
        "outcome": dict(outcome),
        "windows_written": len(lines),
        "windows": windows[:50],
        "seconds": round(time.time() - t0, 1),
    }


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--since-ms", type=int, default=0,
                    help="only late events / dead letters written at or after this (Kafka time, ms)")
    ap.add_argument("--reasons", default=",".join(REPLAYABLE))
    ap.add_argument("--dry-run", action="store_true", help="report what would be written, write nothing")
    ap.add_argument("--out", default=os.path.join(ROOT, "reports", "backfill.json"))
    args = ap.parse_args(argv)
    result = run(args.since_ms, [r for r in args.reasons.split(",") if r], args.dry_run)
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(result, fh, indent=2)
        fh.write("\n")
    log(f"backfill: {result['windows_targeted']} windows checked, outcome {result['outcome']} "
        f"in {result['seconds']} s -> {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
