package com.nurse.stress.prediction;

import com.nurse.stress.prediction.config.JobConfig;
import com.nurse.stress.prediction.model.Alert;
import com.nurse.stress.prediction.model.DeadLetter;
import com.nurse.stress.prediction.model.ParsedRecord;
import com.nurse.stress.prediction.model.Prediction;
import com.nurse.stress.prediction.model.SensorEvent;
import com.nurse.stress.prediction.pipeline.StressPipeline;
import com.sun.net.httpserver.HttpServer;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the real processing graph on a local Flink mini cluster, with a stub
 * HTTP prediction service. Checks windowing, the dead-letter routes (invalid,
 * late, failed prediction) and that nothing valid is lost.
 */
class StressPipelineTest {

    static final List<Prediction> PREDICTIONS = Collections.synchronizedList(new ArrayList<>());
    static final List<DeadLetter> DEAD = Collections.synchronizedList(new ArrayList<>());
    static final List<Alert> ALERTS = Collections.synchronizedList(new ArrayList<>());
    static HttpServer server;

    @BeforeAll
    static void startStub() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/predict", ex -> {
            String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            byte[] resp;
            int code;
            if (!"test-key".equals(ex.getRequestHeaders().getFirst("X-API-Key"))) {
                code = 401;  // the job must send PREDICTION_API_KEY
                resp = "no key".getBytes(StandardCharsets.UTF_8);
            } else if (body.contains("\"nurse_id\":\"BROKEN\"")) {
                code = 500;
                resp = "boom".getBytes(StandardCharsets.UTF_8);
            } else {
                code = 200;
                resp = ("{\"stress_level\":2,\"probabilities\":{\"no_stress\":0.1,\"moderate_stress\":0.2,"
                        + "\"high_stress\":0.7},\"model_version\":\"stub\"}").getBytes(StandardCharsets.UTF_8);
            }
            ex.sendResponseHeaders(code, resp.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(resp);
            }
        });
        server.start();
    }

    @AfterAll
    static void stopStub() {
        server.stop(0);
    }

    static ParsedRecord ev(String id, long tMs) {
        return ParsedRecord.valid(new SensorEvent(id, tMs, 1f, 2f, 60f, 0.5f, 90f, 33f, tMs));
    }

    /** Emits a watermark after every event, so lateness is deterministic in a test. */
    static WatermarkStrategy<ParsedRecord> punctuated(long outOfOrdernessMs) {
        return WatermarkStrategy.<ParsedRecord>forGenerator(ctx -> new WatermarkGenerator<ParsedRecord>() {
                    long max = Long.MIN_VALUE + outOfOrdernessMs + 1;

                    @Override
                    public void onEvent(ParsedRecord r, long ts, WatermarkOutput out) {
                        max = Math.max(max, ts);
                        out.emitWatermark(new Watermark(max - outOfOrdernessMs - 1));
                    }

                    @Override
                    public void onPeriodicEmit(WatermarkOutput out) {}
                })
                .withTimestampAssigner((r, ts) -> r.isValid() ? r.event.eventTimeMs : r.kafkaTimestampMs);
    }

    @Test
    void windowsScoresAndRoutesDeadLetters() throws Exception {
        PREDICTIONS.clear();
        DEAD.clear();
        ALERTS.clear();
        JobConfig cfg = new JobConfig();
        cfg.predictionUrl = "http://127.0.0.1:" + server.getAddress().getPort();
        cfg.predictionApiKey = "test-key";
        cfg.outOfOrdernessMs = 5000;
        cfg.allowedLatenessMs = 10000;
        cfg.asyncTimeoutMs = 20000;

        List<ParsedRecord> input = new ArrayList<>();
        // Nurse A: 60 events in window [0, 30s) and 60 in [30s, 60s).
        for (int i = 0; i < 60; i++) input.add(ev("A", i * 500L));
        // Nurse BROKEN: one window, prediction service returns 500 -> dead letter.
        input.add(ev("BROKEN", 1_000));
        for (int i = 0; i < 60; i++) input.add(ev("A", 30_000 + i * 500L));
        // One invalid record.
        ParsedRecord bad = ParsedRecord.invalid("out_of_range", "HR=999", "A");
        bad.kafkaTimestampMs = 59_000;
        input.add(bad);
        // Push the watermark to 95s, then send an event for the closed [0,30s) window.
        input.add(ev("A", 100_000));
        input.add(ev("A", 10_000));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<ParsedRecord> src = env
                .fromData(input, TypeInformation.of(ParsedRecord.class))
                .assignTimestampsAndWatermarks(punctuated(cfg.outOfOrdernessMs));

        StressPipeline.Outputs out = StressPipeline.build(src, cfg, 30);
        out.predictions.addSink(new SinkFunction<Prediction>() {
            @Override
            public void invoke(Prediction p, Context c) {
                PREDICTIONS.add(p);
            }
        });
        out.deadLetters.addSink(new SinkFunction<DeadLetter>() {
            @Override
            public void invoke(DeadLetter d, Context c) {
                DEAD.add(d);
            }
        });
        out.alerts.addSink(new SinkFunction<Alert>() {
            @Override
            public void invoke(Alert a, Context c) {
                ALERTS.add(a);
            }
        });
        env.execute("pipeline-test");

        // Windows for A: [0,30) and [30,60) with 60 events each, [90,120) with 1.
        Map<Long, Long> eventsPerWindow = PREDICTIONS.stream()
                .filter(p -> p.window.nurseId.equals("A"))
                .collect(Collectors.toMap(p -> p.window.windowStartMs, p -> p.window.nEvents));
        assertEquals(Map.of(0L, 60L, 30_000L, 60L, 90_000L, 1L), eventsPerWindow);
        assertTrue(PREDICTIONS.stream().allMatch(p -> p.stressLevel == 2 && p.window.values.length == 16));

        Map<String, Long> deadByReason = DEAD.stream()
                .collect(Collectors.groupingBy(d -> d.reason, Collectors.counting()));
        assertEquals(Map.of("out_of_range", 1L, "late_event", 1L, "prediction_failed", 1L), deadByReason);
        DeadLetter late = DEAD.stream().filter(d -> d.reason.equals("late_event")).findFirst().orElseThrow();
        assertEquals(10_000L, (long) late.eventTimeMs);
        assertEquals(cfg.lateTopic, late.targetTopic);

        // The stub scores every window P(high) = 0.7. Default rule: open after 3 windows >= 0.6, so A's
        // third window (90s) opens an alert; the end-of-input watermark then closes it (no more data).
        // BROKEN's prediction failed, so it never reaches the alert operator.
        List<String> alerts = ALERTS.stream()
                .map(a -> a.nurseId + " " + a.status + " " + a.reason + " " + a.windowStartMs)
                .collect(Collectors.toList());
        assertEquals(List.of("A open sustained_high 90000", "A resolved no_data 90000"), alerts);
    }
}
