package com.nurse.stress.prediction.processing;

import com.nurse.stress.prediction.model.SensorEvent;
import com.nurse.stress.prediction.model.WindowAccumulator;

/**
 * Java side of the window feature contract. Must match
 * ml_model/stress_ml/features.py exactly; FeatureParityTest checks both
 * against tests/fixtures/feature_parity.json.
 */
public final class Features {
    public static final String[] CHANNELS = {"EDA", "HR", "TEMP", "ACC"};
    public static final String[] STATS = {"mean", "std", "min", "max"};
    public static final String[] FEATURE_NAMES = buildNames();

    private Features() {}

    private static String[] buildNames() {
        String[] names = new String[CHANNELS.length * STATS.length];
        int i = 0;
        for (String c : CHANNELS) {
            for (String s : STATS) {
                names[i++] = c.toLowerCase() + "_" + s;
            }
        }
        return names;
    }

    /** Channel values for one event, in CHANNELS order. ACC is the accelerometer magnitude. */
    public static double[] channelValues(SensorEvent e) {
        double x = e.x, y = e.y, z = e.z;
        return new double[] {e.eda, e.hr, e.temp, Math.sqrt(x * x + y * y + z * z)};
    }

    /** mean, std (population), min, max per channel, in FEATURE_NAMES order. */
    public static double[] compute(WindowAccumulator acc) {
        if (acc.count == 0) {
            throw new IllegalArgumentException("empty window");
        }
        double n = acc.count;
        double[] out = new double[FEATURE_NAMES.length];
        int i = 0;
        for (int c = 0; c < CHANNELS.length; c++) {
            double mean = acc.sum[c] / n;
            double var = Math.max(acc.sumSq[c] / n - mean * mean, 0.0);
            out[i++] = mean;
            out[i++] = Math.sqrt(var);
            out[i++] = acc.min[c];
            out[i++] = acc.max[c];
        }
        return out;
    }
}
