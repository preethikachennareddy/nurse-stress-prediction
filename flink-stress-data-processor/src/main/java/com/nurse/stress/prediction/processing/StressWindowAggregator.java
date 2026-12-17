package com.nurse.stress.prediction.processing;

import com.nurse.stress.prediction.model.SensorEvent;
import com.nurse.stress.prediction.model.WindowAccumulator;
import org.apache.flink.api.common.functions.AggregateFunction;

/** Incremental window aggregation: keeps O(1) state per window instead of buffering events. */
public class StressWindowAggregator implements AggregateFunction<SensorEvent, WindowAccumulator, WindowAccumulator> {

    @Override
    public WindowAccumulator createAccumulator() {
        return new WindowAccumulator();
    }

    @Override
    public WindowAccumulator add(SensorEvent event, WindowAccumulator acc) {
        acc.add(event);
        return acc;
    }

    @Override
    public WindowAccumulator getResult(WindowAccumulator acc) {
        return acc;
    }

    @Override
    public WindowAccumulator merge(WindowAccumulator a, WindowAccumulator b) {
        return a.merge(b);
    }
}
