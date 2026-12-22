package com.nurse.stress.prediction.alerting;

/** What the state machine decided for one window. */
public class AlertEvent {
    public static final String OPEN = "open";
    public static final String RESOLVED = "resolved";

    public final String status;
    public final String reason;
    public final long windowStartMs;
    public final long openedWindowStartMs;
    /** Null for "no_data" (no window triggered it). */
    public final Double pHigh;

    public AlertEvent(String status, String reason, long windowStartMs, long openedWindowStartMs, Double pHigh) {
        this.status = status;
        this.reason = reason;
        this.windowStartMs = windowStartMs;
        this.openedWindowStartMs = openedWindowStartMs;
        this.pHigh = pHigh;
    }

    @Override
    public String toString() {
        return "[" + status + ", " + reason + ", " + windowStartMs + ", " + openedWindowStartMs + "]";
    }
}
