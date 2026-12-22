package com.nurse.stress.prediction.alerting;

/** Per-nurse alert state, kept in Flink keyed state (a POJO, so Flink serializes it efficiently). */
public class AlertState {
    public boolean active;
    public int above;
    public int below;
    public boolean hasLast;
    public long lastWindowStart;
    public long openedWindowStart;

    public AlertState() {}
}
