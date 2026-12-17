package com.nurse.stress.prediction;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nurse.stress.prediction.model.SensorEvent;
import com.nurse.stress.prediction.model.WindowAccumulator;
import com.nurse.stress.prediction.processing.Features;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Train/serve parity: the Java window features must equal the Python
 * features used for training (ml_model/stress_ml/features.py), on the same
 * fixture that tests/test_features.py checks.
 */
class FeatureParityTest {

    static JsonNode fixture() throws Exception {
        return new ObjectMapper().readTree(new File("../tests/fixtures/feature_parity.json"));
    }

    static List<SensorEvent> events(JsonNode c) {
        List<SensorEvent> out = new ArrayList<>();
        long t = 0;
        for (JsonNode e : c.get("events")) {
            out.add(new SensorEvent("N1", t++,
                    (float) e.get("X").asDouble(), (float) e.get("Y").asDouble(), (float) e.get("Z").asDouble(),
                    (float) e.get("EDA").asDouble(), (float) e.get("HR").asDouble(),
                    (float) e.get("TEMP").asDouble(), 0L));
        }
        return out;
    }

    @Test
    void featureNamesMatchPython() throws Exception {
        JsonNode names = fixture().get("feature_names");
        assertEquals(names.size(), Features.FEATURE_NAMES.length);
        for (int i = 0; i < names.size(); i++) {
            assertEquals(names.get(i).asText(), Features.FEATURE_NAMES[i]);
        }
    }

    @Test
    void featuresMatchPythonReference() throws Exception {
        JsonNode fx = fixture();
        double tol = fx.get("tolerance").asDouble();
        for (JsonNode c : fx.get("cases")) {
            WindowAccumulator acc = new WindowAccumulator();
            events(c).forEach(acc::add);
            double[] got = Features.compute(acc);
            for (int i = 0; i < Features.FEATURE_NAMES.length; i++) {
                double want = c.get("expected").get(Features.FEATURE_NAMES[i]).asDouble();
                assertEquals(want, got[i], tol * Math.max(1.0, Math.abs(want)),
                        c.get("name").asText() + " " + Features.FEATURE_NAMES[i]);
            }
        }
    }

    @Test
    void mergingPartialWindowsGivesSameResult() throws Exception {
        JsonNode c = fixture().get("cases").get(0);
        List<SensorEvent> ev = events(c);
        WindowAccumulator whole = new WindowAccumulator();
        WindowAccumulator a = new WindowAccumulator();
        WindowAccumulator b = new WindowAccumulator();
        for (int i = 0; i < ev.size(); i++) {
            whole.add(ev.get(i));
            (i % 3 == 0 ? a : b).add(ev.get(i));
        }
        assertArrayEquals(Features.compute(whole), Features.compute(a.merge(b)), 1e-9);
    }
}
