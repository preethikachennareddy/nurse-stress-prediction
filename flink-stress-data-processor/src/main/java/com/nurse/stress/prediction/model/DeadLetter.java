package com.nurse.stress.prediction.model;

import com.fasterxml.jackson.annotation.JsonIgnore;

/**
 * A message the pipeline could not process, written as JSON to a Kafka topic
 * so it can be inspected and replayed instead of crashing the job.
 *
 * reason: corrupt_avro | missing_field | out_of_range | bad_timestamp |
 *         invalid_id | invalid_site | late_event | prediction_failed | unknown_schema |
 *         schema_registry_unavailable
 */
public class DeadLetter {
    public String reason;
    public String detail;
    /** Where it failed: deserialize, window, predict. */
    public String stage;
    public String nurseId;
    /** Null when the message could not be read far enough to know it. */
    public String site;
    public Long eventTimeMs;
    public String sourceTopic;
    public Integer partition;
    public Long offset;
    public Long kafkaTimestampMs;
    /** Base64 Avro bytes for unreadable messages; JSON of the parsed content otherwise. */
    public String payload;
    public long createdAtMs = System.currentTimeMillis();

    /** Kafka topic this dead letter is written to (not part of the JSON). */
    @JsonIgnore
    public String targetTopic;

    public DeadLetter() {}

    public static DeadLetter fromInvalid(ParsedRecord r, String topic) {
        DeadLetter d = new DeadLetter();
        d.reason = r.errorType;
        d.detail = r.errorDetail;
        d.stage = "deserialize";
        d.nurseId = r.nurseId;
        d.sourceTopic = r.sourceTopic;
        d.partition = r.partition;
        d.offset = r.offset;
        d.kafkaTimestampMs = r.kafkaTimestampMs;
        d.payload = r.rawBase64;
        d.targetTopic = topic;
        return d;
    }

    public static DeadLetter fromLate(SensorEvent e, String topic) {
        DeadLetter d = new DeadLetter();
        d.reason = "late_event";
        d.detail = "arrived after watermark + allowed lateness";
        d.stage = "window";
        d.nurseId = e.id;
        d.site = e.site;
        d.eventTimeMs = e.eventTimeMs;
        d.kafkaTimestampMs = e.kafkaTimestampMs;
        d.payload = String.format(java.util.Locale.ROOT,
                "{\"X\":%s,\"Y\":%s,\"Z\":%s,\"EDA\":%s,\"HR\":%s,\"TEMP\":%s}",
                e.x, e.y, e.z, e.eda, e.hr, e.temp);
        d.targetTopic = topic;
        return d;
    }

    public static DeadLetter fromFailedPrediction(Prediction p, String topic) {
        DeadLetter d = new DeadLetter();
        d.reason = "prediction_failed";
        d.detail = p.error;
        d.stage = "predict";
        d.nurseId = p.window.nurseId;
        d.site = p.window.site;
        d.eventTimeMs = p.window.windowStartMs;
        d.kafkaTimestampMs = p.window.maxKafkaTimestampMs;
        d.payload = "{\"window_start_ms\":" + p.window.windowStartMs + ",\"n_events\":" + p.window.nEvents + "}";
        d.targetTopic = topic;
        return d;
    }
}
