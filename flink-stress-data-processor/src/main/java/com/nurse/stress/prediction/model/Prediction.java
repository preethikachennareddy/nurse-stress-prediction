package com.nurse.stress.prediction.model;

/** A scored window, or a failed scoring attempt (ok == false). */
public class Prediction {
    public WindowFeatures window;
    public boolean ok;
    public int stressLevel = -1;
    public double[] probabilities;
    public String modelVersion;
    public String error;
    public long predictedAtMs;

    public Prediction() {}

    public static Prediction success(WindowFeatures w, int level, double[] probs, String version) {
        Prediction p = new Prediction();
        p.window = w;
        p.ok = true;
        p.stressLevel = level;
        p.probabilities = probs;
        p.modelVersion = version;
        p.predictedAtMs = System.currentTimeMillis();
        return p;
    }

    public static Prediction failed(WindowFeatures w, String error) {
        Prediction p = new Prediction();
        p.window = w;
        p.ok = false;
        p.error = error;
        p.predictedAtMs = System.currentTimeMillis();
        return p;
    }
}
