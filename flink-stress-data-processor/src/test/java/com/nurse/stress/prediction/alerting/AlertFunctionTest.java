package com.nurse.stress.prediction.alerting;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nurse.stress.prediction.config.JobConfig;
import com.nurse.stress.prediction.model.Alert;
import com.nurse.stress.prediction.model.Prediction;
import com.nurse.stress.prediction.model.WindowFeatures;
import com.nurse.stress.prediction.sink.AlertSerializer;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The keyed alert operator: ordering, re-fires, no-data timer, checkpoint/restore, JSON format. */
class AlertFunctionTest {

    static final long W = 30_000;
    static final AlertParams PARAMS = new AlertParams(0.6, 0.45, 2, 2, 600_000);

    static Prediction scored(String nurse, long windowStart, double pHigh) {
        WindowFeatures w = new WindowFeatures();
        w.nurseId = nurse;
        w.windowStartMs = windowStart;
        w.windowEndMs = windowStart + W;
        w.windowSeconds = 30;
        return Prediction.success(w, pHigh >= 0.5 ? 2 : 0, new double[] {1 - pHigh, 0, pHigh}, "v1");
    }

    static KeyedOneInputStreamOperatorTestHarness<String, Prediction, Alert> harness() throws Exception {
        var h = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new AlertFunction(PARAMS, W)), p -> p.window.nurseId, Types.STRING);
        h.open();
        return h;
    }

    static void push(KeyedOneInputStreamOperatorTestHarness<String, Prediction, Alert> h, String nurse, long ws,
                     double p) throws Exception {
        h.processElement(new StreamRecord<>(scored(nurse, ws, p), ws + W - 1));
    }

    static List<String> events(KeyedOneInputStreamOperatorTestHarness<String, Prediction, Alert> h) {
        return h.extractOutputValues().stream()
                .map(a -> a.nurseId + " " + a.status + " " + a.reason + " " + a.windowStartMs)
                .collect(Collectors.toList());
    }

    @Test
    void windowsAreProcessedInOrderEvenWhenScoresArriveOutOfOrder() throws Exception {
        var h = harness();
        // Async scoring returned window 30s before window 0s; both closed by the same watermark.
        push(h, "A", 30_000, 0.9);
        push(h, "A", 0, 0.9);
        h.processWatermark(60_000);
        assertEquals(List.of("A open sustained_high 30000"), events(h));
        Alert a = h.extractOutputValues().get(0);
        assertEquals("A:30000", a.alertId);
        assertEquals("v1", a.modelVersion);
        assertEquals(0.9, a.pHigh, 1e-12);
    }

    @Test
    void refireOfAProcessedWindowIsIgnoredButAnUnprocessedOneIsReplaced() throws Exception {
        var h = harness();
        push(h, "A", 0, 0.9);
        h.processWatermark(29_999);       // window 0 processed (above = 1)
        push(h, "A", 0, 0.1);              // late re-fire of a processed window: ignored
        push(h, "A", 30_000, 0.1);         // first score for window 30s ...
        push(h, "A", 30_000, 0.9);         // ... corrected by a re-fire before the watermark passed it
        h.processWatermark(59_999);
        assertEquals(List.of("A open sustained_high 30000"), events(h));
    }

    @Test
    void noDataTimerClosesAnOpenAlertAndNursesAreIndependent() throws Exception {
        var h = harness();
        push(h, "A", 0, 0.9);
        push(h, "A", 30_000, 0.9);
        push(h, "B", 0, 0.1);
        h.processWatermark(59_999);
        assertEquals(List.of("A open sustained_high 30000"), events(h));
        // No window for A starts within 10 min of 30s: closed once the watermark shows it.
        h.processWatermark(30_000 + 600_000 + W - 1);
        assertEquals(1, h.extractOutputValues().size());
        h.processWatermark(30_000 + 600_000 + W);
        assertEquals(List.of("A open sustained_high 30000", "A resolved no_data 30000"), events(h));
        assertNull(h.extractOutputValues().get(1).pHigh);
    }

    @Test
    void failedPredictionsAreSkipped() throws Exception {
        var h = harness();
        WindowFeatures w = scored("A", 0, 0.9).window;
        h.processElement(new StreamRecord<>(Prediction.failed(w, "boom"), W - 1));
        h.processWatermark(Long.MAX_VALUE);
        assertTrue(h.extractOutputValues().isEmpty());
    }

    @Test
    void stateSurvivesCheckpointAndRestore() throws Exception {
        var h = harness();
        push(h, "A", 0, 0.9);
        h.processWatermark(29_999);   // one window above threshold, alert not open yet
        push(h, "A", 30_000, 0.9);    // parked, not yet processed
        OperatorSubtaskState snapshot = h.snapshot(1L, 1L);
        h.close();

        var restored = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new AlertFunction(PARAMS, W)), (Prediction p) -> p.window.nurseId,
                Types.STRING);
        restored.initializeState(snapshot);
        restored.open();
        restored.processWatermark(59_999);
        assertEquals(List.of("A open sustained_high 30000"), events(restored));
    }

    @Test
    void alertJsonIsSnakeCase() throws Exception {
        Alert a = new Alert();
        a.alertId = "A:0";
        a.nurseId = "A";
        a.status = "open";
        a.pHigh = 0.7;
        a.kOn = 3;
        JsonNode n = new ObjectMapper().readTree(new String(new AlertSerializer("t").toJson(a),
                StandardCharsets.UTF_8));
        assertEquals("A:0", n.get("alert_id").asText());
        assertEquals(0.7, n.get("p_high").asDouble(), 0);
        assertEquals(3, n.get("k_on").asInt());
        assertTrue(n.has("opened_window_start_ms") && n.has("emitted_at_ms"));
    }

    @Test
    void paramsComeFromEnvThenModelThenDefaults() throws Exception {
        JsonNode fromModel = new ObjectMapper().readTree(
                "{\"threshold_on\":0.7,\"threshold_off\":0.55,\"k_on\":4,\"k_off\":3,\"max_gap_ms\":300000}");
        AlertParams m = AlertParams.resolve(new JobConfig(), fromModel);
        assertEquals(0.7, m.thresholdOn);
        assertEquals(4, m.kOn);
        JobConfig cfg = JobConfig.fromMap(Map.of("ALERT_THRESHOLD_ON", "0.8", "ALERT_K_ON", "1"));
        AlertParams e = AlertParams.resolve(cfg, fromModel);
        assertEquals(0.8, e.thresholdOn);
        assertEquals(1, e.kOn);
        assertEquals(0.55, e.thresholdOff);
        AlertParams d = AlertParams.resolve(new JobConfig(), null);
        assertEquals(AlertParams.DEFAULT_THRESHOLD_ON, d.thresholdOn);
        assertEquals(AlertParams.DEFAULT_K_ON, d.kOn);
    }

    @Test
    void eachSiteUsesItsOwnRuleAndAlertIdsIncludeTheSite() throws Exception {
        SiteAlertParams sites = SiteAlertParams.resolve(new com.nurse.stress.prediction.config.JobConfig(),
                null, SiteAlertParamsTest.json(
                        "{\"sites\": {\"ward-a\": {\"alerting\": {\"threshold_on\": 0.5, \"threshold_off\": 0.4, "
                                + "\"k_on\": 1}}, \"ward-b\": {\"alerting\": {\"threshold_on\": 0.5, "
                                + "\"threshold_off\": 0.4, \"k_on\": 2}}}}"));
        var h = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new AlertFunction(sites, W)),
                (Prediction p) -> com.nurse.stress.prediction.model.Sites.key(p.window.site, p.window.nurseId),
                Types.STRING);
        h.open();
        for (String site : new String[] {"ward-a", "ward-b"}) {
            Prediction p = scored("N1", 0, 0.9);
            p.window.site = site;
            h.processElement(new StreamRecord<>(p, W - 1));
        }
        h.processWatermark(W - 1);
        List<Alert> out = h.extractOutputValues();
        assertEquals(1, out.size(), "ward-b needs 2 windows");
        assertEquals("ward-a/N1:0", out.get(0).alertId);
        assertEquals("ward-a", out.get(0).site);
        assertEquals("N1", out.get(0).nurseId);
        assertEquals(1, out.get(0).kOn);
        Prediction second = scored("N1", W, 0.9);
        second.window.site = "ward-b";
        h.processElement(new StreamRecord<>(second, 2 * W - 1));
        h.processWatermark(2 * W - 1);
        out = h.extractOutputValues();
        assertEquals("ward-b/N1:30000", out.get(out.size() - 1).alertId, "opens at its 2nd high window");
        assertEquals(2, out.get(out.size() - 1).kOn);
    }
}
