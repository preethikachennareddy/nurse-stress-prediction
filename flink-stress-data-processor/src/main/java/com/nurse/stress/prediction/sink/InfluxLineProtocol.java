package com.nurse.stress.prediction.sink;

import com.nurse.stress.prediction.model.Prediction;
import com.nurse.stress.prediction.model.Sites;
import com.nurse.stress.prediction.processing.Features;

/**
 * Formats a prediction as one InfluxDB line.
 *
 * The point's identity is (measurement, id tag, window start). Re-writing the
 * same window after a failure-recovery replay therefore overwrites the point
 * instead of duplicating it, which makes the at-least-once sink effectively
 * idempotent.
 */
public final class InfluxLineProtocol {
    public static final String MEASUREMENT = "stress_predictions";

    private InfluxLineProtocol() {}

    public static String format(Prediction p, long writeTimeMs) {
        StringBuilder sb = new StringBuilder(512);
        // Tags in key order (InfluxDB's recommendation). The series is (id, site), so a window
        // replayed after recovery overwrites its own point.
        sb.append(MEASUREMENT).append(",id=").append(escapeTag(p.window.nurseId))
                .append(",site=").append(escapeTag(p.window.site == null ? Sites.DEFAULT : p.window.site)).append(' ');
        sb.append("stress_level=").append(p.stressLevel).append('i');
        for (int i = 0; i < p.probabilities.length; i++) {
            appendDouble(sb, "p_" + i, p.probabilities[i]);
        }
        sb.append(",n_events=").append(p.window.nEvents).append('i');
        sb.append(",window_seconds=").append(p.window.windowSeconds).append('i');
        for (int i = 0; i < Features.FEATURE_NAMES.length; i++) {
            appendDouble(sb, Features.FEATURE_NAMES[i], p.window.values[i]);
        }
        appendDouble(sb, "battery_min", p.window.batteryMin);  // skipped when NaN (writer without the field)
        if (p.window.maxKafkaTimestampMs > 0) {
            sb.append(",e2e_latency_ms=").append(writeTimeMs - p.window.maxKafkaTimestampMs).append('i');
        }
        sb.append(",model_version=\"").append(escapeString(p.modelVersion)).append('"');
        sb.append(' ').append(p.window.windowStartMs);
        return sb.toString();
    }

    private static void appendDouble(StringBuilder sb, String name, double v) {
        if (Double.isFinite(v)) {
            sb.append(',').append(name).append('=').append(Double.toString(v));
        }
    }

    static String escapeTag(String s) {
        return s.replace("\\", "\\\\").replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ");
    }

    static String escapeString(String s) {
        return s == null ? "" : s.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
