package com.nurse.stress.prediction.config;

import java.io.Serializable;
import java.util.Map;

/** All job settings, read from environment variables so docker-compose controls them. */
public class JobConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    public String kafkaBootstrap = "kafka:9092";
    public String sourceTopic = "stress-topic";
    public String dlqTopic = "stress-dlq";
    public String lateTopic = "stress-late-events";
    public String groupId = "flink-stress-consumer";

    /** Base URL of the FastAPI prediction service. */
    public String predictionUrl = "http://stress-prediction-service:5000";
    public int predictionAttempts = 3;
    public long predictionRequestTimeoutMs = 2000;
    public long asyncTimeoutMs = 10000;
    public int asyncCapacity = 100;

    public String influxUrl = "http://influxdb:8086";
    public String influxDb = "flink_sink";
    public int influxBatchSize = 500;
    public long influxFlushIntervalMs = 1000;

    /** Used only if the prediction service cannot be asked for its window size at startup. */
    public int windowSecondsFallback = 30;
    public long outOfOrdernessMs = 5000;
    public long allowedLatenessMs = 10000;
    public long idlenessMs = 30000;

    public long checkpointIntervalMs = 10000;
    public int parallelism = 2;

    public static JobConfig fromEnv() {
        return fromMap(System.getenv());
    }

    public static JobConfig fromMap(Map<String, String> env) {
        JobConfig c = new JobConfig();
        c.kafkaBootstrap = env.getOrDefault("KAFKA_BOOTSTRAP", c.kafkaBootstrap);
        c.sourceTopic = env.getOrDefault("SOURCE_TOPIC", c.sourceTopic);
        c.dlqTopic = env.getOrDefault("DLQ_TOPIC", c.dlqTopic);
        c.lateTopic = env.getOrDefault("LATE_TOPIC", c.lateTopic);
        c.groupId = env.getOrDefault("GROUP_ID", c.groupId);
        c.predictionUrl = env.getOrDefault("PREDICTION_URL", c.predictionUrl);
        c.influxUrl = env.getOrDefault("INFLUX_URL", c.influxUrl);
        c.influxDb = env.getOrDefault("INFLUX_DB", c.influxDb);
        c.windowSecondsFallback = intOf(env, "WINDOW_SECONDS", c.windowSecondsFallback);
        c.outOfOrdernessMs = longOf(env, "OUT_OF_ORDERNESS_MS", c.outOfOrdernessMs);
        c.allowedLatenessMs = longOf(env, "ALLOWED_LATENESS_MS", c.allowedLatenessMs);
        c.idlenessMs = longOf(env, "IDLENESS_MS", c.idlenessMs);
        c.checkpointIntervalMs = longOf(env, "CHECKPOINT_INTERVAL_MS", c.checkpointIntervalMs);
        c.parallelism = intOf(env, "PARALLELISM", c.parallelism);
        return c;
    }

    private static int intOf(Map<String, String> env, String key, int def) {
        String v = env.get(key);
        return v == null || v.isBlank() ? def : Integer.parseInt(v.trim());
    }

    private static long longOf(Map<String, String> env, String key, long def) {
        String v = env.get(key);
        return v == null || v.isBlank() ? def : Long.parseLong(v.trim());
    }
}
