package com.nurse.stress.prediction.processing;

import com.nurse.stress.prediction.model.Sites;
import com.nurse.stress.prediction.model.WindowAccumulator;
import com.nurse.stress.prediction.model.WindowFeatures;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/** Turns the running sums of a fired window into the model's feature vector. */
public class WindowFeaturesFunction
        extends ProcessWindowFunction<WindowAccumulator, WindowFeatures, String, TimeWindow> {

    private final int windowSeconds;
    private transient Counter windowsFired;

    public WindowFeaturesFunction(int windowSeconds) {
        this.windowSeconds = windowSeconds;
    }

    @Override
    public void open(Configuration parameters) {
        windowsFired = getRuntimeContext().getMetricGroup().counter("stressWindowsFired");
    }

    @Override
    public void process(String key, Context ctx, Iterable<WindowAccumulator> input,
                        Collector<WindowFeatures> out) {
        WindowAccumulator acc = input.iterator().next();
        WindowFeatures w = new WindowFeatures();
        w.nurseId = Sites.nurseOf(key);
        w.site = Sites.siteOf(key);
        w.windowStartMs = ctx.window().getStart();
        w.windowEndMs = ctx.window().getEnd();
        w.windowSeconds = windowSeconds;
        w.nEvents = acc.count;
        w.values = Features.compute(acc);
        w.maxKafkaTimestampMs = acc.maxKafkaTimestampMs;
        w.batteryMin = Double.isInfinite(acc.batteryMin) ? Double.NaN : acc.batteryMin;
        w.firedAtMs = System.currentTimeMillis();
        if (windowsFired != null) {
            windowsFired.inc();
        }
        out.collect(w);
    }
}
