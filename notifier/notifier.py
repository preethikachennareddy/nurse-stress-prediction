"""
Alert notifier: stress-alerts (Kafka) -> webhook (Slack-compatible JSON).

    KAFKA_BOOTSTRAP   kafka:9092
    ALERTS_TOPIC      stress-alerts
    WEBHOOK_URL       where to POST (a Slack incoming webhook works: the payload has "text")
    METRICS_PORT      9300 (Prometheus)

Delivery: at-least-once, in order per nurse. A message's offset is committed
only after the webhook accepted it (2xx). If the webhook is down, the
notifier keeps retrying with capped exponential backoff and does not skip
ahead: alerts wait in Kafka instead of being dropped. Flink also writes
at-least-once, so the same (alert_id, status) can arrive twice; it is posted
once per notifier lifetime (bounded memory), and the payload carries alert_id
so the receiver can de-duplicate across restarts.

Metrics:
    stress_alerts_active{site,nurse_id}     1 while an alert is open (from events seen since start)
    stress_alert_notifications_total{status}
    stress_alert_duplicates_total
    stress_alert_webhook_failures_total     failed POST attempts (each retry counts)
    stress_alert_webhook_up                 0 while the webhook is failing
"""
from __future__ import annotations

import json
import logging
import os
import time
import urllib.request
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Callable, Optional

from prometheus_client import Counter, Gauge, start_http_server

log = logging.getLogger("notifier")

ACTIVE = Gauge("stress_alerts_active", "1 while a stress alert is open for the nurse", ["site", "nurse_id"])
NOTIFIED = Counter("stress_alert_notifications_total", "Alert events posted to the webhook", ["status"])
DUPLICATES = Counter("stress_alert_duplicates_total", "Alert events skipped as duplicates")
FAILURES = Counter("stress_alert_webhook_failures_total", "Failed webhook POST attempts")
WEBHOOK_UP = Gauge("stress_alert_webhook_up", "0 while the webhook is failing")


def _ts(ms: Optional[int]) -> str:
    if ms is None:
        return "?"
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def format_message(a: dict) -> str:
    nurse = a.get("nurse_id", "?")
    if a.get("site") and a.get("site") != "default":
        nurse = f"{nurse} ({a['site']})"
    if a.get("status") == "open":
        return (f"[ALERT] Nurse {nurse}: sustained high stress. P(high) {a.get('p_high', 0):.2f}, "
                f"at or above {a.get('threshold_on')} for {a.get('k_on')} consecutive "
                f"{a.get('window_seconds')} s windows, since {_ts(a.get('opened_window_start_ms'))}.")
    why = {"recovered": f"P(high) below {a.get('threshold_off')} for {a.get('k_off')} windows",
           "no_data": "no data from the wearable (device off or shift ended)"}.get(a.get("reason"), a.get("reason"))
    return f"[RESOLVED] Nurse {nurse}: stress alert opened {_ts(a.get('opened_window_start_ms'))} closed ({why})."


def payload(a: dict) -> dict:
    return {"text": format_message(a), "alert": a}


def http_post(url: str, body: dict, timeout_s: float = 5.0) -> int:
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout_s) as r:
        return r.status


class Notifier:
    def __init__(self, post: Callable[[dict], int], max_backoff_s: float = 30.0, remember: int = 10_000,
                 sleep: Callable[[float], None] = time.sleep):
        self.post = post
        self.max_backoff_s = max_backoff_s
        self.sleep = sleep
        self.seen: "OrderedDict[tuple, None]" = OrderedDict()
        self.remember = remember

    def handle(self, alert: dict) -> bool:
        """Posts one alert event, retrying until the webhook accepts it. False = duplicate, skipped."""
        key = (alert.get("alert_id"), alert.get("status"))
        if key in self.seen:
            DUPLICATES.inc()
            return False
        backoff = 0.5
        while True:
            try:
                code = self.post(payload(alert))
                if 200 <= code < 300:
                    break
                raise RuntimeError(f"HTTP {code}")
            except Exception as exc:  # network error or non-2xx: keep the alert, retry
                FAILURES.inc()
                WEBHOOK_UP.set(0)
                log.warning("webhook failed (%s); retrying in %.1fs", exc, backoff)
                self.sleep(backoff)
                backoff = min(backoff * 2, self.max_backoff_s)
        WEBHOOK_UP.set(1)
        NOTIFIED.labels(status=alert.get("status", "unknown")).inc()
        ACTIVE.labels(site=alert.get("site") or "default", nurse_id=alert.get("nurse_id", "?")).set(
            1 if alert.get("status") == "open" else 0)
        self.seen[key] = None
        if len(self.seen) > self.remember:
            self.seen.popitem(last=False)
        log.info("notified: %s", format_message(alert))
        return True


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    from kafka import KafkaConsumer

    url = os.environ["WEBHOOK_URL"]
    start_http_server(int(os.getenv("METRICS_PORT", "9300")))
    WEBHOOK_UP.set(1)
    notifier = Notifier(lambda body: http_post(url, body))
    while True:
        try:
            consumer = KafkaConsumer(os.getenv("ALERTS_TOPIC", "stress-alerts"),
                                     bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                                     group_id=os.getenv("GROUP_ID", "alert-notifier"),
                                     enable_auto_commit=False, auto_offset_reset="earliest")
            break
        except Exception as exc:
            log.info("Kafka not ready (%s)", exc)
            time.sleep(2)
    log.info("consuming alerts, posting to %s", url)
    for msg in consumer:
        try:
            alert = json.loads(msg.value)
        except ValueError:
            log.error("skipping malformed alert at offset %s: %r", msg.offset, msg.value[:200])
            consumer.commit()
            continue
        notifier.handle(alert)
        consumer.commit()


if __name__ == "__main__":
    main()
