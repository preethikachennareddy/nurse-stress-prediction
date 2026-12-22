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
}
