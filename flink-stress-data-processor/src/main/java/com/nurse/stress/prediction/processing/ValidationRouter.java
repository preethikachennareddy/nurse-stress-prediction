package com.nurse.stress.prediction.processing;

import com.nurse.stress.prediction.model.DeadLetter;
import com.nurse.stress.prediction.model.ParsedRecord;
import com.nurse.stress.prediction.model.SensorEvent;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.HashMap;
import java.util.Map;

/** Valid events continue downstream; invalid ones go to a side output (dead-letter topic). */
public class ValidationRouter extends ProcessFunction<ParsedRecord, SensorEvent> {

    public static final OutputTag<DeadLetter> INVALID = new OutputTag<DeadLetter>("invalid-events") {};

    private final String dlqTopic;
    private transient Counter valid;
    private transient Map<String, Counter> invalidByReason;

    public ValidationRouter(String dlqTopic) {
        this.dlqTopic = dlqTopic;
    }

    @Override
    public void open(Configuration parameters) {
        valid = getRuntimeContext().getMetricGroup().counter("stressEventsValid");
        invalidByReason = new HashMap<>();
    }

    private Counter invalidCounter(String reason) {
        return invalidByReason.computeIfAbsent(reason, r -> getRuntimeContext().getMetricGroup()
                .addGroup("reason", r).counter("stressEventsInvalid"));
    }

    @Override
    public void processElement(ParsedRecord record, Context ctx, Collector<SensorEvent> out) {
        if (record.isValid()) {
            valid.inc();
            out.collect(record.event);
        } else {
            invalidCounter(record.errorType).inc();
            ctx.output(INVALID, DeadLetter.fromInvalid(record, dlqTopic));
        }
    }
}
