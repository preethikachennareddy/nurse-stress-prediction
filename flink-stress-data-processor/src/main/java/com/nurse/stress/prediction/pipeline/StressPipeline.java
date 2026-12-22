package com.nurse.stress.prediction.pipeline;

import com.nurse.stress.prediction.alerting.AlertFunction;
import com.nurse.stress.prediction.alerting.AlertParams;
import com.nurse.stress.prediction.alerting.SiteAlertParams;
import com.nurse.stress.prediction.config.JobConfig;
import com.nurse.stress.prediction.model.Alert;
import com.nurse.stress.prediction.model.DeadLetter;
import com.nurse.stress.prediction.model.ParsedRecord;
import com.nurse.stress.prediction.model.Prediction;
import com.nurse.stress.prediction.model.SensorEvent;
import com.nurse.stress.prediction.model.Sites;
import com.nurse.stress.prediction.model.WindowFeatures;
import com.nurse.stress.prediction.processing.LateEventHandler;
import com.nurse.stress.prediction.processing.PredictionAsyncFunction;
import com.nurse.stress.prediction.processing.PredictionRouter;
import com.nurse.stress.prediction.processing.StressWindowAggregator;
import com.nurse.stress.prediction.processing.ValidationRouter;
import com.nurse.stress.prediction.processing.WindowFeaturesFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * The processing graph, independent of Kafka and InfluxDB so it can be tested
 * with an in-memory source (see StressPipelineTest).
 *
 * <pre>
 * source ─► validate ─┬─► keyBy(nurse) ─► event-time window ─► features ─► predict (async) ─► route ─► predictions
 *                     │                        │                                              │    └─► keyBy(nurse) ─► alerts
 *                     └─ invalid ──────────────┴─ late events ────────────────────────────────┴─ failed ─► dead letters
 * </pre>
 */
public final class StressPipeline {

    public static final OutputTag<SensorEvent> LATE = new OutputTag<SensorEvent>("late-events") {};

    private StressPipeline() {}

    public static final class Outputs {
        public final DataStream<Prediction> predictions;
        public final DataStream<DeadLetter> deadLetters;
        public final DataStream<Alert> alerts;

        Outputs(DataStream<Prediction> predictions, DataStream<DeadLetter> deadLetters, DataStream<Alert> alerts) {
            this.predictions = predictions;
            this.deadLetters = deadLetters;
            this.alerts = alerts;
        }
    }

    /**
     * Event time comes from the record's own timestamp, not from arrival
     * time. The watermark trails the highest event time seen by
     * {@code outOfOrdernessMs}; idle partitions stop holding it back after
     * {@code idlenessMs}. Invalid records fall back to the Kafka timestamp.
     */
    public static WatermarkStrategy<ParsedRecord> watermarks(JobConfig cfg) {
        return WatermarkStrategy
                .<ParsedRecord>forBoundedOutOfOrderness(Duration.ofMillis(cfg.outOfOrdernessMs))
                .withTimestampAssigner((r, kafkaTs) -> r.isValid() ? r.event.eventTimeMs : kafkaTs)
                .withIdleness(Duration.ofMillis(cfg.idlenessMs));
    }

    public static Outputs build(DataStream<ParsedRecord> records, JobConfig cfg, int windowSeconds) {
        return build(records, cfg, windowSeconds, SiteAlertParams.single(AlertParams.resolve(cfg, null)));
    }

    public static Outputs build(DataStream<ParsedRecord> records, JobConfig cfg, int windowSeconds,
                                AlertParams alertParams) {
        return build(records, cfg, windowSeconds, SiteAlertParams.single(alertParams));
    }

    public static Outputs build(DataStream<ParsedRecord> records, JobConfig cfg, int windowSeconds,
                                SiteAlertParams alertParams) {
        SingleOutputStreamOperator<SensorEvent> valid = records
                .process(new ValidationRouter(cfg.dlqTopic))
                .name("validate").uid("validate");

        SingleOutputStreamOperator<WindowFeatures> windows = valid
                .keyBy(e -> Sites.key(e.site, e.id))
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(windowSeconds)))
                // A window fires when the watermark passes its end; events up to
                // allowedLateness later re-fire it with corrected features (the
                // InfluxDB point is overwritten). Anything later goes to LATE.
                .allowedLateness(Duration.ofMillis(cfg.allowedLatenessMs))
                .sideOutputLateData(LATE)
                .aggregate(new StressWindowAggregator(), new WindowFeaturesFunction(windowSeconds))
                .name("window-features").uid("window-features");

        DataStream<DeadLetter> late = windows.getSideOutput(LATE)
                .map(new LateEventHandler(cfg.lateTopic))
                .name("late-events").uid("late-events");

        // Unordered async I/O: results may overtake each other, but never cross a watermark.
        DataStream<Prediction> scored = AsyncDataStream.unorderedWait(
                        windows,
                        new PredictionAsyncFunction(cfg.predictionUrl, cfg.predictionAttempts,
                                cfg.predictionRequestTimeoutMs, 500).withApiKey(cfg.predictionApiKey),
                        cfg.asyncTimeoutMs, TimeUnit.MILLISECONDS, cfg.asyncCapacity)
                .name("predict").uid("predict");

        SingleOutputStreamOperator<Prediction> routed = scored
                .process(new PredictionRouter(cfg.dlqTopic))
                .name("route-predictions").uid("route-predictions");

        DataStream<DeadLetter> deadLetters = valid.getSideOutput(ValidationRouter.INVALID)
                .union(late, routed.getSideOutput(PredictionRouter.FAILED));

        DataStream<Alert> alerts = routed
                .keyBy(p -> Sites.key(p.window.site, p.window.nurseId))
                .process(new AlertFunction(alertParams, windowSeconds * 1000L))
                .name("alerts").uid("alerts");

        return new Outputs(routed, deadLetters, alerts);
    }
}
