package com.nurse.stress.prediction.processing;

import com.nurse.stress.prediction.model.DeadLetter;
import com.nurse.stress.prediction.model.SensorEvent;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;

/**
 * Events that arrive after watermark + allowed lateness can no longer update
 * their window. Instead of being silently dropped (Flink's default), they are
 * counted and written to a separate topic, so late data is visible and could
 * be backfilled by a batch job.
 */
public class LateEventHandler extends RichMapFunction<SensorEvent, DeadLetter> {

    private final String lateTopic;
    private transient Counter late;

    public LateEventHandler(String lateTopic) {
        this.lateTopic = lateTopic;
    }

    @Override
    public void open(Configuration parameters) {
        late = getRuntimeContext().getMetricGroup().counter("stressEventsLate");
    }

    @Override
    public DeadLetter map(SensorEvent e) {
        late.inc();
        return DeadLetter.fromLate(e, lateTopic);
    }
}
