package com.nurse.stress.prediction.alerting;

import java.util.ArrayList;
import java.util.List;

/**
 * The alert rule, step by step. Same logic as ml_model/stress_ml/alerts.py:step;
 * both are checked against tests/fixtures/alert_parity.json.
 *
 * <ul>
 *   <li>OPEN after kOn consecutive windows with P(high) >= thresholdOn.</li>
 *   <li>RESOLVED after kOff consecutive windows with P(high) < thresholdOff (hysteresis).</li>
 *   <li>RESOLVED (no_data) when the next window starts more than maxGapMs after the last one.</li>
 *   <li>Windows not newer than the last one processed (re-fires, duplicates) are ignored.</li>
 * </ul>
 */
public final class AlertStateMachine {
    private AlertStateMachine() {}

    public static List<AlertEvent> step(AlertState s, AlertParams p, long windowStart, double pHigh) {
        List<AlertEvent> out = new ArrayList<>(2);
        if (s.hasLast) {
            if (windowStart <= s.lastWindowStart) {
                return out;
            }
            if (windowStart - s.lastWindowStart > p.maxGapMs) {
                out.addAll(expire(s));
            }
        }
        s.above = pHigh >= p.thresholdOn ? s.above + 1 : 0;
        s.below = pHigh < p.thresholdOff ? s.below + 1 : 0;
        if (!s.active && s.above >= p.kOn) {
            s.active = true;
            s.below = 0;
            s.openedWindowStart = windowStart;
            out.add(new AlertEvent(AlertEvent.OPEN, "sustained_high", windowStart, windowStart, pHigh));
        } else if (s.active && s.below >= p.kOff) {
            out.add(new AlertEvent(AlertEvent.RESOLVED, "recovered", windowStart, s.openedWindowStart, pHigh));
            s.active = false;
            s.above = 0;
        }
        s.hasLast = true;
        s.lastWindowStart = windowStart;
        return out;
    }

    /** The nurse's data stopped: close an open alert and reset the counters (keeps lastWindowStart). */
    public static List<AlertEvent> expire(AlertState s) {
        List<AlertEvent> out = new ArrayList<>(1);
        if (s.active) {
            out.add(new AlertEvent(AlertEvent.RESOLVED, "no_data", s.lastWindowStart, s.openedWindowStart, null));
        }
        s.active = false;
        s.above = 0;
        s.below = 0;
        return out;
    }
}
