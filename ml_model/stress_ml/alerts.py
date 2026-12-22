"""
Alerts a charge nurse could use: rules, the reference state machine, and the
evaluation on held-out nurses.

Rule (per nurse, windows in window-start order; mirrored in Java by
flink-stress-data-processor/.../alerting/AlertStateMachine.java and checked
against tests/fixtures/alert_parity.json from both sides):

* OPEN when P(high stress) >= threshold_on for k_on consecutive windows.
* RESOLVED when P(high stress) < threshold_off for k_off consecutive windows
  (threshold_off < threshold_on: hysteresis, so an alert does not flap when
  the probability hovers around one line).
* RESOLVED (reason no_data) when the next window starts more than max_gap_ms
  after the previous one (the nurse took the device off / the shift ended);
  counters reset.
* Windows that are not newer than the last one processed (re-fires of a late
  window, duplicates) are ignored.

Evaluation (`evaluate`): every window of a held-out nurse is scored by a
model trained on the other nurses, then calibrated by a calibrator fit on
the other nurses' out-of-fold predictions. Ground truth episodes are runs of
consecutive high-stress windows (>= MIN_EPISODE_WINDOWS). Metrics:

* alerts per nurse-hour (how often the charge nurse is interrupted),
* episode recall (share of episodes during which an alert was open),
* alert precision (share of alerts whose open span overlaps an episode),
* time to alert (open window end minus episode start; 0 if already open).

Parameter choice is nested too: for each held-out nurse, (threshold_on, k_on)
is picked on the other nurses by the rule below, and the metrics reported are
the pooled metrics of those per-nurse choices. The deployed parameters are
picked by the same rule on all nurses.

Selection rule (fixed before seeing real results): maximise episode F1
subject to at most ALERT_BUDGET_PER_NURSE_HOUR alerts per nurse-hour; if no
setting meets the budget, take the one with the fewest alerts.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from itertools import product
from typing import Callable, Dict, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

HIGH = 2
MIN_EPISODE_WINDOWS = 2
ALERT_BUDGET_PER_NURSE_HOUR = 1.0
HYSTERESIS = 0.15
K_OFF = 2
MAX_GAP_MS = 10 * 60 * 1000
THRESHOLDS = tuple(float(round(x, 2)) for x in np.arange(0.40, 0.851, 0.05))
K_ON = (1, 2, 3, 4, 6)
DEFAULTS = {"threshold_on": 0.6, "threshold_off": 0.45, "k_on": 3, "k_off": K_OFF, "max_gap_ms": MAX_GAP_MS}


@dataclass(frozen=True)
class AlertParams:
    threshold_on: float
    threshold_off: float
    k_on: int
    k_off: int = K_OFF
    max_gap_ms: int = MAX_GAP_MS

    @classmethod
    def with_hysteresis(cls, threshold_on: float, k_on: int, hysteresis: float = HYSTERESIS) -> "AlertParams":
        return cls(threshold_on, round(threshold_on - hysteresis, 4), k_on)


@dataclass
class AlertState:
    """Per-nurse state; the Java class has the same fields (kept in Flink keyed state)."""
    active: bool = False
    above: int = 0
    below: int = 0
    last_window_start: Optional[int] = None
    opened_window_start: Optional[int] = None


@dataclass
class AlertEvent:
    status: str            # "open" | "resolved"
    reason: str            # "sustained_high" | "recovered" | "no_data"
    window_start_ms: int   # the window that triggered the event
    opened_window_start_ms: int
    p_high: Optional[float]

    def as_tuple(self) -> Tuple:
        return (self.status, self.reason, self.window_start_ms, self.opened_window_start_ms)


def step(s: AlertState, prm: AlertParams, window_start: int, p_high: float) -> List[AlertEvent]:
    """Feeds one scored window into the state machine; returns the events it causes."""
    out: List[AlertEvent] = []
    if s.last_window_start is not None:
        if window_start <= s.last_window_start:
            return out  # re-fire or duplicate: already decided on this window
        if window_start - s.last_window_start > prm.max_gap_ms:
            if s.active:
                out.append(AlertEvent("resolved", "no_data", s.last_window_start, s.opened_window_start, None))
            s.active, s.above, s.below, s.opened_window_start = False, 0, 0, None
    s.above = s.above + 1 if p_high >= prm.threshold_on else 0
    s.below = s.below + 1 if p_high < prm.threshold_off else 0
    if not s.active and s.above >= prm.k_on:
        s.active, s.below, s.opened_window_start = True, 0, window_start
        out.append(AlertEvent("open", "sustained_high", window_start, window_start, p_high))
    elif s.active and s.below >= prm.k_off:
        out.append(AlertEvent("resolved", "recovered", window_start, s.opened_window_start, p_high))
        s.active, s.above, s.opened_window_start = False, 0, None
    s.last_window_start = window_start
    return out


def run(prm: AlertParams, starts: Sequence[int], p_high: Sequence[float]) -> List[AlertEvent]:
    s = AlertState()
    events: List[AlertEvent] = []
    for ws, p in zip(starts, p_high, strict=True):
        events += step(s, prm, int(ws), float(p))
    return events


# ---------------------------------------------------------------- evaluation
@dataclass
class Counts:
    alerts: int = 0
    true_alerts: int = 0
    episodes: int = 0
    detected: int = 0
    hours: float = 0.0
    delays_s: List[float] = field(default_factory=list)

    def __iadd__(self, o: "Counts") -> "Counts":
        self.alerts += o.alerts
        self.true_alerts += o.true_alerts
        self.episodes += o.episodes
        self.detected += o.detected
        self.hours += o.hours
        self.delays_s += o.delays_s
        return self

    def metrics(self) -> Dict:
        prec = self.true_alerts / self.alerts if self.alerts else float("nan")
        rec = self.detected / self.episodes if self.episodes else float("nan")
        f1 = 2 * prec * rec / (prec + rec) if self.alerts and self.episodes and (prec + rec) > 0 else 0.0
        d = np.array(self.delays_s)
        return {"alerts": self.alerts, "alerts_per_nurse_hour": self.alerts / self.hours if self.hours else float("nan"),
                "episodes": self.episodes, "episode_recall": rec, "alert_precision": prec, "f1": f1,
                "time_to_alert_median_s": float(np.median(d)) if len(d) else float("nan"),
                "time_to_alert_p90_s": float(np.percentile(d, 90)) if len(d) else float("nan"),
                "nurse_hours": self.hours}


def episodes(starts: np.ndarray, labels: np.ndarray, window_ms: int) -> List[Tuple[int, int]]:
    """(first, last) window index of each run of consecutive high-stress windows."""
    runs, i, n = [], 0, len(starts)
    while i < n:
        if labels[i] != HIGH:
            i += 1
            continue
        j = i
        while j + 1 < n and labels[j + 1] == HIGH and starts[j + 1] - starts[j] == window_ms:
            j += 1
        if j - i + 1 >= MIN_EPISODE_WINDOWS:
            runs.append((i, j))
        i = j + 1
    return runs


def score_nurse(prm: AlertParams, starts: np.ndarray, labels: np.ndarray, p_high: np.ndarray,
                window_ms: int) -> Counts:
    events = run(prm, starts, p_high)
    idx = {int(s): k for k, s in enumerate(starts)}
    active = np.zeros(len(starts), dtype=bool)
    spans = []
    open_at = None
    for e in events:
        if e.status == "open":
            open_at = idx[e.window_start_ms]
        else:
            close = idx[e.window_start_ms]
            spans.append((open_at, close))
            open_at = None
    if open_at is not None:
        spans.append((open_at, len(starts) - 1))
    for a, b in spans:
        active[a:b + 1] = True
    eps = episodes(starts, labels, window_ms)
    is_high = labels == HIGH
    c = Counts(alerts=len(spans), episodes=len(eps), hours=len(starts) * window_ms / 3_600_000)
    c.true_alerts = sum(bool(is_high[a:b + 1].any()) for a, b in spans)
    for a, b in eps:
        hit = np.flatnonzero(active[a:b + 1])
        if len(hit):
            c.detected += 1
            first = a + hit[0]
            opened_before = first == a and any(sa < a <= sb for sa, sb in spans)
            c.delays_s.append(0.0 if opened_before else (starts[first] + window_ms - starts[a]) / 1000)
    return c


def _grid() -> List[AlertParams]:
    return [AlertParams.with_hysteresis(t, k) for t, k in product(THRESHOLDS, K_ON)]


def _select(per_param: Dict[AlertParams, Counts]) -> AlertParams:
    ok = {p: c.metrics() for p, c in per_param.items()}
    within = [p for p, m in ok.items() if m["alerts_per_nurse_hour"] <= ALERT_BUDGET_PER_NURSE_HOUR]
    if within:
        return max(within, key=lambda p: (ok[p]["f1"], -ok[p]["alerts_per_nurse_hour"], -p.k_on))
    return min(ok, key=lambda p: ok[p]["alerts_per_nurse_hour"])


def _clean(m: Dict) -> Dict:
    return {k: (None if isinstance(v, float) and not np.isfinite(v) else (round(v, 4) if isinstance(v, float) else v))
            for k, v in m.items()}


def evaluate(windows: pd.DataFrame, p_high: np.ndarray, window_s: int) -> Dict:
    """windows: id, window_start, label for every scored window (held-out predictions in p_high)."""
    window_ms = window_s * 1000
    d = windows[["id", "window_start", "label"]].copy()
    d["p_high"] = p_high
    d = d.sort_values(["id", "window_start"], kind="mergesort")
    nurses = {n: (g["window_start"].to_numpy(np.int64), g["label"].to_numpy(), g["p_high"].to_numpy())
              for n, g in d.groupby("id", sort=True)}
    grid = _grid()
    per_nurse = {n: {p: score_nurse(p, *v, window_ms) for p in grid} for n, v in nurses.items()}

    def pooled(exclude: Optional[str]) -> Dict[AlertParams, Counts]:
        tot = {p: Counts() for p in grid}
        for n, by_p in per_nurse.items():
            if n != exclude:
                for p, c in by_p.items():
                    tot[p] += c
        return tot

    nested, chosen_per_nurse = Counts(), {}
    for n in nurses:
        prm = _select(pooled(exclude=n))
        chosen_per_nurse[n] = asdict(prm)
        nested += per_nurse[n][prm]
    everyone = pooled(None)
    deployed = _select(everyone)
    no_hyst = AlertParams(deployed.threshold_on, deployed.threshold_on, deployed.k_on, 1)
    nh = Counts()
    for v in nurses.values():
        nh += score_nurse(no_hyst, *v, window_ms)
    return {
        "window_seconds": window_s,
        "nurses": len(nurses),
        "budget_alerts_per_nurse_hour": ALERT_BUDGET_PER_NURSE_HOUR,
        "rule": (f"maximise episode F1 with <= {ALERT_BUDGET_PER_NURSE_HOUR} alerts per nurse-hour "
                 f"(else fewest alerts); hysteresis {HYSTERESIS}, k_off {K_OFF}, "
                 f"episodes >= {MIN_EPISODE_WINDOWS} consecutive high-stress windows"),
        "nested_held_out": _clean(nested.metrics()),
        "chosen_per_held_out_nurse": chosen_per_nurse,
        "deployed": asdict(deployed),
        "deployed_on_all_nurses": _clean(everyone[deployed].metrics()),
        "without_hysteresis_at_deployed": _clean(nh.metrics()),
        "tradeoff": [{**asdict(p), **_clean(c.metrics())} for p, c in everyone.items()],
    }


def held_out_all_windows(all_windows: pd.DataFrame, pure_mask: np.ndarray, feature_cols: Sequence[str],
                         make_model: Callable, proba_fn: Callable, calibrate_fn: Callable) -> np.ndarray:
    """P(high) for EVERY window of each nurse (Flink scores them all, not only label-pure
    ones), from a model trained on the other nurses' label-pure windows and calibrated
    by `calibrate_fn(held_out_nurse, proba)` (fit without that nurse)."""
    out = np.zeros(len(all_windows))
    ids = all_windows["id"].to_numpy()
    x = all_windows[list(feature_cols)]
    y = all_windows["label"].to_numpy()
    for n in np.unique(ids):
        tr = (ids != n) & pure_mask
        te = ids == n
        m = make_model().fit(x[tr], y[tr])
        out[te] = calibrate_fn(n, proba_fn(m, x[te]))[:, HIGH]
    return out
