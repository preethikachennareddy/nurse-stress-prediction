package com.nurse.stress.prediction.alerting;

import com.nurse.stress.prediction.model.Alert;
import com.nurse.stress.prediction.model.Prediction;
import com.nurse.stress.prediction.model.Sites;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Per-nurse alerting on scored windows (keyed by site/nurse; the rule can differ per site).
 *
 * Ordering: async scoring may emit a nurse's windows out of order, but never
 * past the watermark that closed them. So each prediction is parked in
 * {@code pending} and an event-time timer at the window's end processes all
 * parked windows up to that time in window-start order. A re-fired window
 * (late data within allowed lateness) replaces its parked score if it has not
 * been processed yet; otherwise it is ignored, like a duplicate.
 *
 * No data: a second timer at lastWindowStart + maxGap + window closes an open
 * alert once the watermark shows no window started within maxGap.
 *
 * State (alert state, parked windows) is in the checkpoint; a TTL drops nurses
 * not seen for a day. Output is at-least-once; Alert.alertId lets consumers
 * de-duplicate.
 */
public class AlertFunction extends KeyedProcessFunction<String, Prediction, Alert> {

    static final Duration STATE_TTL = Duration.ofHours(24);

    private final SiteAlertParams sites;
    private final long windowMs;

    private transient ValueState<AlertState> state;
    private transient MapState<Long, Double> pendingP;
    private transient MapState<Long, String> pendingVersion;
    private transient ValueState<Long> gapTimer;
    private transient Counter opened;
    private transient Counter resolved;
    private transient Counter ignored;

    public AlertFunction(AlertParams params, long windowMs) {
        this(SiteAlertParams.single(params), windowMs);
    }

    public AlertFunction(SiteAlertParams sites, long windowMs) {
        this.sites = sites;
        this.windowMs = windowMs;
    }

    @Override
    public void open(Configuration parameters) {
        StateTtlConfig ttl = StateTtlConfig.newBuilder(STATE_TTL)
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();
        ValueStateDescriptor<AlertState> sd = new ValueStateDescriptor<>("alert-state", AlertState.class);
        sd.enableTimeToLive(ttl);
        MapStateDescriptor<Long, Double> pd = new MapStateDescriptor<>("pending-p-high", Types.LONG, Types.DOUBLE);
        pd.enableTimeToLive(ttl);
        MapStateDescriptor<Long, String> vd = new MapStateDescriptor<>("pending-version", Types.LONG, Types.STRING);
        vd.enableTimeToLive(ttl);
        ValueStateDescriptor<Long> gd = new ValueStateDescriptor<>("gap-timer", Types.LONG);
        gd.enableTimeToLive(ttl);
        state = getRuntimeContext().getState(sd);
        pendingP = getRuntimeContext().getMapState(pd);
        pendingVersion = getRuntimeContext().getMapState(vd);
        gapTimer = getRuntimeContext().getState(gd);
        var g = getRuntimeContext().getMetricGroup();
        opened = g.counter("stressAlertsOpened");
        resolved = g.counter("stressAlertsResolved");
        ignored = g.counter("stressAlertWindowsIgnored");
    }

    @Override
    public void processElement(Prediction p, Context ctx, Collector<Alert> out) throws Exception {
        if (!p.ok || p.probabilities == null || p.probabilities.length < 3 || Double.isNaN(p.probabilities[2])) {
            return;
        }
        AlertState s = state.value();
        long ws = p.window.windowStartMs;
        if (s != null && s.hasLast && ws <= s.lastWindowStart) {
            ignored.inc();
            return;
        }
        pendingP.put(ws, p.probabilities[2]);
        pendingVersion.put(ws, p.modelVersion == null ? "unknown" : p.modelVersion);
        ctx.timerService().registerEventTimeTimer(ws + windowMs - 1);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Alert> out) throws Exception {
        AlertState s = state.value();
        if (s == null) {
            s = new AlertState();
        }
        List<Long> due = new ArrayList<>();
        for (Map.Entry<Long, Double> e : pendingP.entries()) {
            if (e.getKey() + windowMs - 1 <= timestamp) {
                due.add(e.getKey());
            }
        }
        due.sort(Long::compare);
        String key = ctx.getCurrentKey();
        AlertParams params = sites.forSite(Sites.siteOf(key));
        for (long ws : due) {
            String version = pendingVersion.get(ws);
            for (AlertEvent ev : AlertStateMachine.step(s, params, ws, pendingP.get(ws))) {
                out.collect(toAlert(key, params, ev, version));
            }
            pendingP.remove(ws);
            pendingVersion.remove(ws);
        }
        if (!due.isEmpty()) {
            Long old = gapTimer.value();
            if (old != null) {
                ctx.timerService().deleteEventTimeTimer(old);
            }
            long t = s.lastWindowStart + params.maxGapMs + windowMs;
            ctx.timerService().registerEventTimeTimer(t);
            gapTimer.update(t);
        } else {
            Long g = gapTimer.value();
            if (g != null && g == timestamp) {
                for (AlertEvent ev : AlertStateMachine.expire(s)) {
                    out.collect(toAlert(key, params, ev, null));
                }
                gapTimer.clear();
            }
        }
        state.update(s);
    }

    private Alert toAlert(String key, AlertParams params, AlertEvent ev, String version) {
        if (AlertEvent.OPEN.equals(ev.status)) {
            opened.inc();
        } else {
            resolved.inc();
        }
        Alert a = new Alert();
        a.alertId = key + ":" + ev.openedWindowStartMs;
        a.nurseId = Sites.nurseOf(key);
        a.site = Sites.siteOf(key);
        a.status = ev.status;
        a.reason = ev.reason;
        a.windowStartMs = ev.windowStartMs;
        a.openedWindowStartMs = ev.openedWindowStartMs;
        a.pHigh = ev.pHigh;
        a.thresholdOn = params.thresholdOn;
        a.thresholdOff = params.thresholdOff;
        a.kOn = params.kOn;
        a.kOff = params.kOff;
        a.windowSeconds = (int) (windowMs / 1000);
        a.modelVersion = version;
        a.emittedAtMs = System.currentTimeMillis();
        return a;
    }
}
