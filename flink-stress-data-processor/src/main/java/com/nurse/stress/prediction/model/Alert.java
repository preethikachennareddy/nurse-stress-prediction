package com.nurse.stress.prediction.model;

/** One alert event, written as JSON to the stress-alerts topic (keyed by nurse id). */
public class Alert {
    /** site + "/" + nurseId + ":" + openedWindowStartMs. Open and resolved events of one alert share it, and it is
     *  the same after a replay, so consumers can de-duplicate on (alertId, status). */
    public String alertId;
    public String nurseId;
    public String site;
    public String status;
    public String reason;
    public long windowStartMs;
    public long openedWindowStartMs;
    public Double pHigh;
    public double thresholdOn;
    public double thresholdOff;
    public int kOn;
    public int kOff;
    public int windowSeconds;
    public String modelVersion;
    public long emittedAtMs;

    public Alert() {}
}
