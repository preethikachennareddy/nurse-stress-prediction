package com.nurse.stress.prediction.model;

import com.nurse.stress.prediction.processing.Features;

/**
 * Running sums for one nurse window: count, sum, sum of squares, min and max
 * per channel. Enough to compute mean / std / min / max at the end, in O(1)
 * memory, and mergeable across partial aggregates.
 */
public class WindowAccumulator {
    public long count;
    public double[] sum = new double[Features.CHANNELS.length];
    public double[] sumSq = new double[Features.CHANNELS.length];
    public double[] min = filled(Double.POSITIVE_INFINITY);
    public double[] max = filled(Double.NEGATIVE_INFINITY);
    /** Latest Kafka ingest timestamp seen in this window (for end-to-end latency). */
    public long maxKafkaTimestampMs = Long.MIN_VALUE;
    /** Lowest battery reported in the window (+inf: none reported). */
    public double batteryMin = Double.POSITIVE_INFINITY;

    public WindowAccumulator() {}

    private static double[] filled(double v) {
        double[] a = new double[Features.CHANNELS.length];
        java.util.Arrays.fill(a, v);
        return a;
    }

    public void add(SensorEvent e) {
        double[] values = Features.channelValues(e);
        for (int c = 0; c < values.length; c++) {
            double v = values[c];
            sum[c] += v;
            sumSq[c] += v * v;
            if (v < min[c]) min[c] = v;
            if (v > max[c]) max[c] = v;
        }
        count++;
        if (!Float.isNaN(e.batteryLevel) && e.batteryLevel < batteryMin) {
            batteryMin = e.batteryLevel;
        }
        if (e.kafkaTimestampMs > maxKafkaTimestampMs) {
            maxKafkaTimestampMs = e.kafkaTimestampMs;
        }
    }

    public WindowAccumulator merge(WindowAccumulator other) {
        WindowAccumulator m = new WindowAccumulator();
        m.count = count + other.count;
        for (int c = 0; c < sum.length; c++) {
            m.sum[c] = sum[c] + other.sum[c];
            m.sumSq[c] = sumSq[c] + other.sumSq[c];
            m.min[c] = Math.min(min[c], other.min[c]);
            m.max[c] = Math.max(max[c], other.max[c]);
        }
        m.maxKafkaTimestampMs = Math.max(maxKafkaTimestampMs, other.maxKafkaTimestampMs);
        m.batteryMin = Math.min(batteryMin, other.batteryMin);
        return m;
    }
}
