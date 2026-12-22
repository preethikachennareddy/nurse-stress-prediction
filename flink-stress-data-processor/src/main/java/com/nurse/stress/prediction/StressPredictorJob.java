package com.nurse.stress.prediction;

import com.nurse.stress.prediction.alerting.SiteAlertParams;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.File;
import java.io.IOException;
import com.nurse.stress.prediction.config.JobConfig;
import com.nurse.stress.prediction.model.Alert;
import com.nurse.stress.prediction.model.ParsedRecord;
import com.nurse.stress.prediction.pipeline.StressPipeline;
import com.nurse.stress.prediction.sink.AlertSerializer;
import com.nurse.stress.prediction.sink.DeadLetterSerializer;
import com.nurse.stress.prediction.sink.InfluxSink;
import com.nurse.stress.prediction.source.SensorRecordDeserializer;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/**
 * Entry point. Wires Kafka in, InfluxDB + dead-letter topics out, around the
 * processing graph in {@link StressPipeline}.
 *
 * Fault tolerance:
 *  - Exactly-once checkpoints every CHECKPOINT_INTERVAL_MS, stored on a volume
 *    shared by JobManager and TaskManager (state.checkpoints.dir in compose).
 *  - Kafka offsets are part of the checkpoint, so after a TaskManager crash the
 *    job rewinds the source to the checkpointed offsets and window state to the
 *    matching snapshot: no event is lost or double counted in a window.
 *  - Offsets are also committed to Kafka on checkpoint; if the whole cluster is
 *    recreated, the job resumes from the committed offsets instead of the start.
 *  - Checkpoints are retained on cancellation so the job can be restarted from
 *    one manually (flink run -s <path>).
 *  - Restart strategy (fixed delay) is set in the cluster config.
 */
public class StressPredictorJob {
    private static final Logger LOG = LoggerFactory.getLogger(StressPredictorJob.class);

    /** The sites file, or null if there is none. A file that exists but does not parse fails the job. */
    static JsonNode readSites(String path) throws IOException {
        File f = new File(path);
        if (!f.exists()) {
            LOG.warn("no sites file at {}: every site uses the model's alert rule", path);
            return null;
        }
        return new ObjectMapper().readTree(f);
    }

    public static void main(String[] args) throws Exception {
        JobConfig cfg = JobConfig.fromEnv();
        ModelContract.Info model = ModelContract.fetch(cfg.predictionUrl, cfg.predictionApiKey, cfg.windowSecondsFallback, 60);
        int windowSeconds = model.windowSeconds;
        SiteAlertParams alertParams = SiteAlertParams.resolve(cfg, model.alerting, readSites(cfg.sitesConfig));
        LOG.info("alert rule: {}", alertParams);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(cfg.parallelism);
        env.enableCheckpointing(cfg.checkpointIntervalMs, CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig cp = env.getCheckpointConfig();
        cp.setMinPauseBetweenCheckpoints(cfg.checkpointIntervalMs / 2);
        cp.setCheckpointTimeout(60_000);
        cp.setTolerableCheckpointFailureNumber(3);
        cp.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        KafkaSource<ParsedRecord> source = KafkaSource.<ParsedRecord>builder()
                .setBootstrapServers(cfg.kafkaBootstrap)
                .setTopics(cfg.sourceTopic)
                .setGroupId(cfg.groupId)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new SensorRecordDeserializer(cfg.schemaRegistryUrl))
                .setProperty("commit.offsets.on.checkpoint", "true")
                .build();

        StressPipeline.Outputs out = StressPipeline.build(
                env.fromSource(source, StressPipeline.watermarks(cfg), "kafka-sensor-events")
                        .uid("kafka-source"),
                cfg, windowSeconds, alertParams);

        out.predictions
                .addSink(new InfluxSink(cfg.influxUrl, cfg.influxDb, cfg.influxBatchSize, cfg.influxFlushIntervalMs))
                .name("influxdb-sink").uid("influxdb-sink");

        KafkaSink<com.nurse.stress.prediction.model.DeadLetter> dlqSink =
                KafkaSink.<com.nurse.stress.prediction.model.DeadLetter>builder()
                        .setBootstrapServers(cfg.kafkaBootstrap)
                        .setRecordSerializer(new DeadLetterSerializer())
                        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                        .build();
        out.deadLetters.sinkTo(dlqSink).name("dead-letter-sink").uid("dead-letter-sink");

        // At-least-once; Alert.alertId is stable across replays, so the notifier de-duplicates.
        KafkaSink<Alert> alertSink = KafkaSink.<Alert>builder()
                .setBootstrapServers(cfg.kafkaBootstrap)
                .setRecordSerializer(new AlertSerializer(cfg.alertsTopic))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
        out.alerts.sinkTo(alertSink).name("alerts-sink").uid("alerts-sink");

        env.execute("nurse-stress-prediction (window=" + windowSeconds + "s)");
    }
}
