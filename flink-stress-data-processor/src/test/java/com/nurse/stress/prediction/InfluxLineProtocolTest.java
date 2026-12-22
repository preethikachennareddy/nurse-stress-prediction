package com.nurse.stress.prediction;

import com.nurse.stress.prediction.model.Prediction;
import com.nurse.stress.prediction.model.WindowFeatures;
import com.nurse.stress.prediction.processing.Features;
import com.nurse.stress.prediction.sink.InfluxLineProtocol;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

class InfluxLineProtocolTest {

    @Test
    void formatsOnePointPerWindowKeyedByWindowStart() {
        WindowFeatures w = new WindowFeatures();
        w.nurseId = "6D";
        w.windowStartMs = 1_700_000_000_000L;
        w.windowSeconds = 30;
        w.nEvents = 960;
        w.values = new double[Features.FEATURE_NAMES.length];
        w.values[4] = 88.5; // hr_mean
        w.maxKafkaTimestampMs = 1_700_000_031_000L;
        Prediction p = Prediction.success(w, 2, new double[] {0.1, 0.2, 0.7}, "lgbm-v1");

        String line = InfluxLineProtocol.format(p, 1_700_000_031_250L);

        assertTrue(line.startsWith("stress_predictions,id=6D,site=default stress_level=2i,p_0=0.1,p_1=0.2,p_2=0.7"),
                line);
        w.site = "ward-a";
        assertTrue(InfluxLineProtocol.format(p, 1_700_000_031_250L)
                .startsWith("stress_predictions,id=6D,site=ward-a stress_level=2i"));
        assertTrue(line.contains(",hr_mean=88.5"), line);
        assertTrue(line.contains(",n_events=960i"), line);
        assertTrue(line.contains(",e2e_latency_ms=250i"), line);
        assertTrue(line.contains(",model_version=\"lgbm-v1\""), line);
        assertTrue(line.endsWith(" 1700000000000"), line);
    }

    @Test
    void batteryMinIsWrittenOnlyWhenReported() {
        WindowFeatures w = new WindowFeatures();
        w.nurseId = "6D";
        w.windowStartMs = 1_700_000_000_000L;
        w.values = new double[Features.FEATURE_NAMES.length];
        Prediction p = Prediction.success(w, 0, new double[] {0.8, 0.1, 0.1}, "v");
        assertTrue(!InfluxLineProtocol.format(p, 0L).contains("battery_min"));
        w.batteryMin = 41.5;
        assertTrue(InfluxLineProtocol.format(p, 0L).contains(",battery_min=41.5"));
    }

    @Test
    void accumulatorKeepsTheLowestBatteryAcrossMerges() {
        com.nurse.stress.prediction.model.WindowAccumulator a = new com.nurse.stress.prediction.model.WindowAccumulator();
        com.nurse.stress.prediction.model.WindowAccumulator b = new com.nurse.stress.prediction.model.WindowAccumulator();
        com.nurse.stress.prediction.model.SensorEvent e = new com.nurse.stress.prediction.model.SensorEvent(
                "6D", 0L, 1f, 1f, 1f, 1f, 80f, 33f, 0L);
        a.add(e);                       // no battery reported
        assertTrue(Double.isInfinite(a.batteryMin));
        e.batteryLevel = 60f;
        b.add(e);
        e.batteryLevel = 55f;
        b.add(e);
        org.junit.jupiter.api.Assertions.assertEquals(55.0, a.merge(b).batteryMin, 0.0);
    }
}
