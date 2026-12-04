package com.nurse.stress.prediction.model;

/**
 * Result of deserializing + validating one Kafka message. Exactly one of
 * {@code event} (valid) or {@code errorType} (invalid) is set.
 *
 * Deserialization never throws: a bad message becomes an invalid ParsedRecord
 * and is routed to the dead-letter topic instead of failing the job.
 */
public class ParsedRecord {
    public SensorEvent event;
    public String errorType;
    public String errorDetail;
    /** Original bytes, base64, kept only for invalid records so they can be replayed. */
    public String rawBase64;
    public String nurseId;

    public String sourceTopic;
    public int partition;
    public long offset;
    public long kafkaTimestampMs;

    public ParsedRecord() {}

    public static ParsedRecord valid(SensorEvent event) {
        ParsedRecord r = new ParsedRecord();
        r.event = event;
        r.nurseId = event.id;
        r.kafkaTimestampMs = event.kafkaTimestampMs;
        return r;
    }

    public static ParsedRecord invalid(String errorType, String detail, String nurseId) {
        ParsedRecord r = new ParsedRecord();
        r.errorType = errorType;
        r.errorDetail = detail;
        r.nurseId = nurseId;
        return r;
    }

    public boolean isValid() {
        return event != null;
    }

    public ParsedRecord withSource(String topic, int partition, long offset, long kafkaTimestampMs) {
        this.sourceTopic = topic;
        this.partition = partition;
        this.offset = offset;
        this.kafkaTimestampMs = kafkaTimestampMs;
        if (event != null) {
            event.kafkaTimestampMs = kafkaTimestampMs;
        }
        return this;
    }
}
