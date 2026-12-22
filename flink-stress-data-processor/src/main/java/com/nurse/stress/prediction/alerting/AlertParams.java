package com.nurse.stress.prediction.alerting;

import com.fasterxml.jackson.databind.JsonNode;
import com.nurse.stress.prediction.config.JobConfig;

import java.io.Serializable;

/**
 * When an alert opens and closes. Chosen on held-out nurses at training time
 * (ml_model/stress_ml/alerts.py, exported in metadata.json "alerting") and read
 * from the prediction service at startup; ALERT_* env vars override it.
 */
public class AlertParams implements Serializable {
    private static final long serialVersionUID = 1L;

    public static final double DEFAULT_THRESHOLD_ON = 0.6;
    public static final double DEFAULT_THRESHOLD_OFF = 0.45;
    public static final int DEFAULT_K_ON = 3;
    public static final int DEFAULT_K_OFF = 2;
    public static final long DEFAULT_MAX_GAP_MS = 10 * 60 * 1000L;

    public double thresholdOn = DEFAULT_THRESHOLD_ON;
    public double thresholdOff = DEFAULT_THRESHOLD_OFF;
    public int kOn = DEFAULT_K_ON;
    public int kOff = DEFAULT_K_OFF;
    public long maxGapMs = DEFAULT_MAX_GAP_MS;

    public AlertParams() {}

    public AlertParams(double thresholdOn, double thresholdOff, int kOn, int kOff, long maxGapMs) {
        this.thresholdOn = thresholdOn;
        this.thresholdOff = thresholdOff;
        this.kOn = kOn;
        this.kOff = kOff;
        this.maxGapMs = maxGapMs;
        validate();
    }

    public AlertParams validate() {
        if (!(thresholdOff <= thresholdOn) || thresholdOn < 0 || thresholdOn > 1 || kOn < 1 || kOff < 1
                || maxGapMs <= 0) {
            throw new IllegalArgumentException("invalid alert params " + this);
        }
        return this;
    }

    /**
     * Precedence: ALERT_* env vars (JobConfig), then the model's metadata ("alerting" in
     * GET /v1/model, may be null), then the defaults.
     */
    public static AlertParams resolve(JobConfig cfg, JsonNode fromModel) {
        return resolve(cfg, fromModel, null);
    }

    /**
     * Precedence: ALERT_* env vars, then the site's entry in the sites file (may be null),
     * then the model's metadata, then the defaults. Each field is resolved on its own, so a
     * site can change only its threshold and keep the model's K.
     */
    public static AlertParams resolve(JobConfig cfg, JsonNode fromModel, JsonNode fromSite) {
        AlertParams p = new AlertParams();
        p.apply(fromModel);
        p.apply(fromSite);
        if (cfg.alertThresholdOn != null) p.thresholdOn = cfg.alertThresholdOn;
        if (cfg.alertThresholdOff != null) p.thresholdOff = cfg.alertThresholdOff;
        if (cfg.alertKOn != null) p.kOn = cfg.alertKOn;
        if (cfg.alertKOff != null) p.kOff = cfg.alertKOff;
        if (cfg.alertMaxGapMs != null) p.maxGapMs = cfg.alertMaxGapMs;
        return p.validate();
    }

    private void apply(JsonNode n) {
        if (n == null || !n.isObject()) {
            return;
        }
        thresholdOn = n.path("threshold_on").asDouble(thresholdOn);
        thresholdOff = n.path("threshold_off").asDouble(thresholdOff);
        kOn = n.path("k_on").asInt(kOn);
        kOff = n.path("k_off").asInt(kOff);
        maxGapMs = n.path("max_gap_ms").asLong(maxGapMs);
    }

    @Override
    public String toString() {
        return String.format("on>=%.3f x%d, off<%.3f x%d, maxGap=%dms", thresholdOn, kOn, thresholdOff, kOff,
                maxGapMs);
    }
}
