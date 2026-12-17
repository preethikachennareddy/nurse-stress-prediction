package com.nurse.stress.prediction.sink;

import com.nurse.stress.prediction.model.Prediction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Histogram;
import org.apache.flink.runtime.metrics.DescriptiveStatisticsHistogram;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Batched InfluxDB writer.
 *
 * Delivery guarantee: at-least-once. The buffer is flushed before every
 * checkpoint completes (snapshotState), so a checkpoint never covers
 * predictions that were not yet written. After a failure, Flink replays from
 * the last checkpoint and may write some windows again; because each point is
 * keyed by (nurse id, window start) the rewrite overwrites rather than
 * duplicates, so the end result is the same as exactly-once.
 *
 * Also records end-to-end latency (Kafka ingest of the newest event in the
 * window -> written to InfluxDB) as a histogram; Prometheus exports p50/p95/p99.
 */
public class InfluxSink extends RichSinkFunction<Prediction> implements CheckpointedFunction {
    private static final Logger LOG = LoggerFactory.getLogger(InfluxSink.class);

    private final String writeUrl;
    private final int batchSize;
    private final long flushIntervalMs;

    private transient List<String> lines;
    private transient List<long[]> timings; // {maxKafkaTs, firedAt}
    private transient ScheduledExecutorService flusher;
    private transient volatile Exception asyncError;
    private transient Histogram e2eLatency;
    private transient Histogram pipelineLatency;
    private transient Counter written;
    private transient Counter writeErrors;

    public InfluxSink(String influxUrl, String database, int batchSize, long flushIntervalMs) {
        this.writeUrl = influxUrl + "/write?db=" + database + "&precision=ms";
        this.batchSize = batchSize;
        this.flushIntervalMs = flushIntervalMs;
    }

    @Override
    public void open(Configuration parameters) {
        lines = new ArrayList<>();
        timings = new ArrayList<>();
        var group = getRuntimeContext().getMetricGroup();
        e2eLatency = group.histogram("stressE2eLatencyMs", new DescriptiveStatisticsHistogram(2000));
        pipelineLatency = group.histogram("stressPipelineLatencyMs", new DescriptiveStatisticsHistogram(2000));
        written = group.counter("stressPredictionsWritten");
        writeErrors = group.counter("stressInfluxWriteErrors");
        flusher = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "influx-flusher");
            t.setDaemon(true);
            return t;
        });
        flusher.scheduleWithFixedDelay(() -> {
            try {
                flush();
            } catch (Exception e) {
                asyncError = e;
            }
        }, flushIntervalMs, flushIntervalMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void invoke(Prediction p, Context ctx) throws Exception {
        if (asyncError != null) {
            // Fail the task so Flink restarts from the last checkpoint.
            throw new IOException("InfluxDB write failed", asyncError);
        }
        boolean full;
        synchronized (this) {
            lines.add(InfluxLineProtocol.format(p, System.currentTimeMillis()));
            timings.add(new long[] {p.window.maxKafkaTimestampMs, p.window.firedAtMs});
            full = lines.size() >= batchSize;
        }
        if (full) {
            flush();
        }
    }

    synchronized void flush() throws IOException {
        if (lines == null || lines.isEmpty()) {
            return;
        }
        String body = String.join("\n", lines);
        IOException last = null;
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                int code = post(body);
                if (code >= 400 && code < 500) {
                    // Malformed batch: retrying cannot help and failing would crash-loop the job.
                    LOG.error("InfluxDB rejected batch of {} lines (HTTP {}); dropping it", lines.size(), code);
                    writeErrors.inc();
                    lines.clear();
                    timings.clear();
                    return;
                }
                long now = System.currentTimeMillis();
                for (long[] t : timings) {
                    if (t[0] > 0) e2eLatency.update(now - t[0]);
                    if (t[1] > 0) pipelineLatency.update(now - t[1]);
                }
                written.inc(lines.size());
                lines.clear();
                timings.clear();
                return;
            } catch (IOException e) {
                last = e;
                writeErrors.inc();
                try {
                    Thread.sleep(200L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
        throw last;
    }

    private int post(String body) throws IOException {
        HttpURLConnection con = (HttpURLConnection) new URL(writeUrl).openConnection();
        con.setRequestMethod("POST");
        con.setDoOutput(true);
        con.setConnectTimeout(3000);
        con.setReadTimeout(5000);
        try (OutputStream os = con.getOutputStream()) {
            os.write(body.getBytes(StandardCharsets.UTF_8));
        }
        int code = con.getResponseCode();
        con.disconnect();
        if (code >= 500) {
            throw new IOException("InfluxDB returned HTTP " + code);
        }
        return code;
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        flush();
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // Nothing to restore: un-flushed lines are re-produced by the replay.
    }

    @Override
    public void close() throws Exception {
        if (flusher != null) {
            flusher.shutdownNow();
        }
        if (asyncError == null) {
            flush();
        }
    }
}
