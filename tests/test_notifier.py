"""notifier/notifier.py: message text, retries without skipping, de-duplication, metrics."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "notifier"))
from prometheus_client import REGISTRY  # noqa: E402

import notifier as nt  # noqa: E402

OPEN = {"alert_id": "6D:1000", "nurse_id": "6D", "status": "open", "reason": "sustained_high",
        "window_start_ms": 1_000, "opened_window_start_ms": 1_000, "p_high": 0.8312, "threshold_on": 0.6,
        "threshold_off": 0.45, "k_on": 3, "k_off": 2, "window_seconds": 30}
RESOLVED = {**OPEN, "status": "resolved", "reason": "recovered", "window_start_ms": 91_000, "p_high": 0.2}


def metric(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


def test_messages_are_readable():
    assert nt.format_message(OPEN) == ("[ALERT] Nurse 6D: sustained high stress. P(high) 0.83, at or above 0.6 "
                                       "for 3 consecutive 30 s windows, since 1970-01-01 00:00 UTC.")
    assert "P(high) below 0.45 for 2 windows" in nt.format_message(RESOLVED)
    assert "no data from the wearable" in nt.format_message({**RESOLVED, "reason": "no_data", "p_high": None})
    body = nt.payload(OPEN)
    assert body["alert"] == OPEN and body["text"].startswith("[ALERT]")


def test_retries_until_the_webhook_accepts_then_updates_metrics():
    calls, sleeps = [], []
    responses = iter([RuntimeError("connection refused"), 503, 200])

    def post(body):
        calls.append(body)
        r = next(responses)
        if isinstance(r, Exception):
            raise r
        return r

    failures = metric("stress_alert_webhook_failures_total")
    n = nt.Notifier(post, sleep=sleeps.append)
    assert n.handle(OPEN) is True
    assert len(calls) == 3 and sleeps == [0.5, 1.0]  # exponential backoff
    assert metric("stress_alert_webhook_failures_total") == failures + 2
    assert metric("stress_alerts_active", site="default", nurse_id="6D") == 1
    assert metric("stress_alert_webhook_up") == 1


def test_duplicates_are_posted_once_and_resolve_clears_the_gauge():
    posted = []
    n = nt.Notifier(lambda b: posted.append(b) or 200, sleep=lambda s: None)
    dup = metric("stress_alert_duplicates_total")
    assert n.handle({**OPEN, "alert_id": "BG:5", "nurse_id": "BG"})
    assert not n.handle({**OPEN, "alert_id": "BG:5", "nurse_id": "BG"})
    assert n.handle({**RESOLVED, "alert_id": "BG:5", "nurse_id": "BG"})
    assert len(posted) == 2 and metric("stress_alert_duplicates_total") == dup + 1
    assert metric("stress_alerts_active", site="default", nurse_id="BG") == 0


def test_backoff_is_capped():
    sleeps = []
    attempts = iter([500] * 8 + [200])
    nt.Notifier(lambda b: next(attempts), max_backoff_s=4, sleep=sleeps.append).handle({**OPEN, "alert_id": "X:1"})
    assert sleeps == [0.5, 1, 2, 4, 4, 4, 4, 4]


@pytest.mark.parametrize("remember", [2])
def test_memory_of_seen_alerts_is_bounded(remember):
    n = nt.Notifier(lambda b: 200, remember=remember, sleep=lambda s: None)
    for i in range(5):
        n.handle({**OPEN, "alert_id": f"Z:{i}"})
    assert len(n.seen) == remember


def test_message_names_the_site_when_there_is_one():
    from notifier import format_message
    a = {"nurse_id": "6D", "site": "ward-a", "status": "open", "p_high": 0.8, "threshold_on": 0.6, "k_on": 3,
         "window_seconds": 30, "opened_window_start_ms": 0}
    assert format_message(a).startswith("[ALERT] Nurse 6D (ward-a): sustained high stress.")
    assert format_message({**a, "site": "default"}).startswith("[ALERT] Nurse 6D: ")
