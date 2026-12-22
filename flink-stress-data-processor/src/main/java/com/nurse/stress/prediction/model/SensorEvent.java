package com.nurse.stress.prediction.model;

/** One validated sensor sample. Public fields + no-arg constructor make it a Flink POJO. */
public class SensorEvent {
    public String id;
    /** Site the nurse belongs to ({@link Sites#DEFAULT} when the producer sent none). */
    public String site = Sites.DEFAULT;
    public long eventTimeMs;
    public float x;
    public float y;
    public float z;
    public float eda;
    public float hr;
    public float temp;
    /** Wearable battery in percent (schema v3); NaN when the writer did not report it. Not a model feature. */
    public float batteryLevel = Float.NaN;
    /** Kafka record timestamp (when the producer sent it). Used for end-to-end latency. */
    public long kafkaTimestampMs;

    public SensorEvent() {}

    public SensorEvent(String id, long eventTimeMs, float x, float y, float z,
                       float eda, float hr, float temp, long kafkaTimestampMs) {
        this.id = id;
        this.eventTimeMs = eventTimeMs;
        this.x = x;
        this.y = y;
        this.z = z;
        this.eda = eda;
        this.hr = hr;
        this.temp = temp;
        this.kafkaTimestampMs = kafkaTimestampMs;
    }

    @Override
    public String toString() {
        return "SensorEvent{" + id + "@" + eventTimeMs + ", hr=" + hr + ", eda=" + eda + ", temp=" + temp + "}";
    }
}
