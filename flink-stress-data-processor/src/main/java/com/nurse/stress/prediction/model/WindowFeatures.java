package com.nurse.stress.prediction.model;

/** Features for one nurse and one event-time window, ready to be scored. */
public class WindowFeatures {
    public String nurseId;
    public String site = Sites.DEFAULT;
    public long windowStartMs;
    public long windowEndMs;
    public int windowSeconds;
    public long nEvents;
    /** Values in the order of {@code Features.FEATURE_NAMES}. */
    public double[] values;
    public long maxKafkaTimestampMs;
    /** Processing time when the window fired (watermark passed its end). */
    public long firedAtMs;

    public WindowFeatures() {}
}
