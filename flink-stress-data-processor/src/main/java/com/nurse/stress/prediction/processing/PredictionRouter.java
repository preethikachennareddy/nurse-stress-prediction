package com.nurse.stress.prediction.processing;

import com.nurse.stress.prediction.model.DeadLetter;
import com.nurse.stress.prediction.model.Prediction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Successful predictions go on to InfluxDB; failed ones to the dead-letter topic.
 * Also counts predictions per stress class, which Grafana uses to chart the
 * prediction distribution over time (drift).
 */
public class PredictionRouter extends ProcessFunction<Prediction, Prediction> {

    public static final OutputTag<DeadLetter> FAILED = new OutputTag<DeadLetter>("failed-predictions") {};

    private final String dlqTopic;
    private transient Counter failed;
    private transient Counter[] byClass;

    public PredictionRouter(String dlqTopic) {
        this.dlqTopic = dlqTopic;
    }

    @Override
    public void open(Configuration parameters) {
        failed = getRuntimeContext().getMetricGroup().counter("stressPredictionsFailed");
        byClass = new Counter[3];
        for (int c = 0; c < byClass.length; c++) {
            byClass[c] = getRuntimeContext().getMetricGroup()
                    .addGroup("stress_class", String.valueOf(c)).counter("stressPredictions");
        }
    }

    @Override
    public void processElement(Prediction p, Context ctx, Collector<Prediction> out) {
        if (p.ok) {
            if (p.stressLevel >= 0 && p.stressLevel < byClass.length) {
                byClass[p.stressLevel].inc();
            }
            out.collect(p);
        } else {
            failed.inc();
            ctx.output(FAILED, DeadLetter.fromFailedPrediction(p, dlqTopic));
        }
    }
}
