"""Alert rules (stress_ml/alerts.py): state machine, parity fixture, episode scoring, nested choice."""
import json
import os

import numpy as np
import pandas as pd
import pytest

from stress_ml import alerts as al

FIXTURE = os.path.join(os.path.dirname(__file__), "fixtures", "alert_parity.json")
CASES = json.load(open(FIXTURE))["cases"]


@pytest.mark.parametrize("case", CASES, ids=[c["name"] for c in CASES])
def test_state_machine_matches_parity_fixture(case):
    prm = al.AlertParams(**case["params"])
    events = al.run(prm, [w[0] for w in case["windows"]], [w[1] for w in case["windows"]])
    assert [list(e.as_tuple()) for e in events] == case["events"]


W = 30_000


def test_episode_detection_precision_and_time_to_alert():
    #            0  1  2  3  4  5  6  7  8  9
    labels = np.array([0, 2, 2, 2, 0, 0, 2, 0, 2, 2])
    p_high = np.array([.1, .9, .9, .9, .1, .1, .9, .1, .1, .1])
    starts = np.arange(10) * W
    prm = al.AlertParams(0.6, 0.45, k_on=2, k_off=2)
    c = al.score_nurse(prm, starts, labels, p_high, W)
    # Episodes (>= 2 consecutive high windows): [1..3] and [8..9]; window 6 alone is not an episode.
    assert c.episodes == 2
    # One alert: opens at window 2 (2nd window above), closes at window 5 (2nd window below 0.45).
    assert c.alerts == 1 and c.true_alerts == 1
    # Episode 1 caught; delay = end of window 2 - start of window 1 = 2 windows. Episode 2 missed.
    assert c.detected == 1 and c.delays_s == [2 * W / 1000]
    m = c.metrics()
    assert m["episode_recall"] == 0.5 and m["alert_precision"] == 1.0
    assert m["alerts_per_nurse_hour"] == pytest.approx(1 / (10 * 30 / 3600))


def test_alert_already_open_when_episode_starts_counts_zero_delay():
    labels = np.array([0, 0, 2, 2])
    p_high = np.array([.9, .9, .9, .9])
    c = al.score_nurse(al.AlertParams(0.6, 0.45, 1, 2), np.arange(4) * W, labels, p_high, W)
    assert c.detected == 1 and c.delays_s == [0.0]


def test_false_alarm_lowers_precision():
    labels = np.array([0, 0, 0, 0])
    c = al.score_nurse(al.AlertParams(0.6, 0.45, 1, 1), np.arange(4) * W, labels, np.array([.9, .1, .9, .1]), W)
    assert c.alerts == 2 and c.true_alerts == 0 and c.episodes == 0


def _nurses(n=6, windows=480, seed=0):
    """4 h per nurse in 20 min segments; about one high-stress episode every 2 hours."""
    rng = np.random.default_rng(seed)
    rows = []
    for k in range(n):
        labels = np.repeat(rng.choice([0, 0, 0, 1, 2], windows // 40), 40)
        p = np.clip(np.where(labels == 2, 0.75, 0.2) + rng.normal(0, 0.15, len(labels)), 0, 1)
        for i, (y, q) in enumerate(zip(labels, p, strict=True)):
            rows.append({"id": f"N{k}", "window_start": i * W, "label": int(y), "p": q})
    return pd.DataFrame(rows)


def test_nested_evaluation_respects_the_budget_and_reports_the_tradeoff():
    d = _nurses()
    r = al.evaluate(d, d["p"].to_numpy(), 30)
    assert len(r["chosen_per_held_out_nurse"]) == 6
    assert r["deployed_on_all_nurses"]["alerts_per_nurse_hour"] <= al.ALERT_BUDGET_PER_NURSE_HOUR
    assert r["nested_held_out"]["episode_recall"] > 0.5  # an informative score is caught most of the time
    assert len(r["tradeoff"]) == len(al.THRESHOLDS) * len(al.K_ON)
    # Hysteresis exists to cut flapping: never more alerts with it than without.
    assert r["without_hysteresis_at_deployed"]["alerts"] >= r["deployed_on_all_nurses"]["alerts"]
    json.dumps(r)  # serialisable (no NaN objects that break JSON readers, no numpy types)
    d0 = r["deployed"]
    assert d0["threshold_off"] == pytest.approx(d0["threshold_on"] - al.HYSTERESIS)
