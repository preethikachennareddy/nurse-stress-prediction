package com.nurse.stress.prediction.processing;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.nurse.stress.prediction.model.Prediction;
import com.nurse.stress.prediction.model.WindowFeatures;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Scores each window with the prediction service, without blocking the task
 * thread (Flink async I/O).
 *
 * Failure handling: connection errors and 5xx are retried with linear backoff.
 * 4xx (e.g. window-size contract mismatch) is not retried. Either way the
 * function never fails the job: it emits a failed Prediction, which the
 * PredictionRouter sends to the dead-letter topic.
 */
public class PredictionAsyncFunction extends RichAsyncFunction<WindowFeatures, Prediction> {

    private final String baseUrl;
    private final int maxAttempts;
    private final long requestTimeoutMs;
    private final long backoffMs;
    /** Sent as X-API-Key when set (API_KEYS on the API side). */
    private String apiKey;

    private transient HttpClient client;
    private transient ObjectMapper mapper;

    public PredictionAsyncFunction(String baseUrl, int maxAttempts, long requestTimeoutMs, long backoffMs) {
        this.baseUrl = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.maxAttempts = maxAttempts;
        this.requestTimeoutMs = requestTimeoutMs;
        this.backoffMs = backoffMs;
    }

    public PredictionAsyncFunction withApiKey(String key) {
        this.apiKey = key == null || key.isBlank() ? null : key;
        return this;
    }

    /** Request id the API logs with this call: site/nurse/window start, so a window can be traced. */
    static String requestId(WindowFeatures w) {
        return w.site + "/" + w.nurseId + "/" + w.windowStartMs;
    }

    @Override
    public void open(Configuration parameters) {
        // HTTP/1.1 explicitly: by default the JDK client sends an "Upgrade: h2c" request on plain
        // HTTP, and uvicorn drops the request body on upgrade requests (the API then sees no body).
        client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(requestTimeoutMs))
                .build();
        mapper = new ObjectMapper();
    }

    String requestBody(WindowFeatures w) throws Exception {
        ObjectNode body = mapper.createObjectNode();
        body.put("nurse_id", w.nurseId);
        body.put("window_seconds", w.windowSeconds);
        body.put("window_start_ms", w.windowStartMs);
        ObjectNode features = body.putObject("features");
        for (int i = 0; i < Features.FEATURE_NAMES.length; i++) {
            features.put(Features.FEATURE_NAMES[i], w.values[i]);
        }
        return mapper.writeValueAsString(body);
    }

    Prediction parse(WindowFeatures w, String json) throws Exception {
        JsonNode node = mapper.readTree(json);
        int level = node.get("stress_level").asInt();
        JsonNode probs = node.get("probabilities");
        double[] p = {
                probs.path("no_stress").asDouble(Double.NaN),
                probs.path("moderate_stress").asDouble(Double.NaN),
                probs.path("high_stress").asDouble(Double.NaN)};
        return Prediction.success(w, level, p, node.path("model_version").asText("unknown"));
    }

    @Override
    public void asyncInvoke(WindowFeatures w, ResultFuture<Prediction> resultFuture) {
        HttpRequest request;
        try {
            HttpRequest.Builder b = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/v1/predict"))
                    .timeout(Duration.ofMillis(requestTimeoutMs))
                    .header("Content-Type", "application/json")
                    .header("X-Request-ID", requestId(w))
                    .POST(HttpRequest.BodyPublishers.ofString(requestBody(w)));
            if (apiKey != null) {
                b.header("X-API-Key", apiKey);
            }
            request = b.build();
        } catch (Exception e) {
            resultFuture.complete(Collections.singleton(Prediction.failed(w, "bad request: " + e)));
            return;
        }
        call(w, request, 1).whenComplete((p, err) -> resultFuture.complete(Collections.singleton(
                err == null ? p : Prediction.failed(w, err.toString()))));
    }

    private CompletableFuture<Prediction> call(WindowFeatures w, HttpRequest request, int attempt) {
        return client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                .handle((resp, err) -> {
                    if (err == null && resp.statusCode() == 200) {
                        try {
                            return CompletableFuture.completedFuture(parse(w, resp.body()));
                        } catch (Exception e) {
                            return CompletableFuture.completedFuture(Prediction.failed(w, "bad response: " + e));
                        }
                    }
                    // 429: rate-limited, retried after the backoff like a 5xx.
                    boolean retryable = err != null || resp.statusCode() >= 500 || resp.statusCode() == 429;
                    String msg = err != null ? err.toString()
                            : "HTTP " + resp.statusCode() + ": " + truncate(resp.body());
                    if (retryable && attempt < maxAttempts) {
                        return CompletableFuture
                                .runAsync(() -> { }, CompletableFuture.delayedExecutor(
                                        backoffMs * attempt, TimeUnit.MILLISECONDS))
                                .thenCompose(ignored -> call(w, request, attempt + 1));
                    }
                    return CompletableFuture.completedFuture(
                            Prediction.failed(w, msg + " (attempt " + attempt + ")"));
                })
                .thenCompose(f -> f);
    }

    @Override
    public void timeout(WindowFeatures w, ResultFuture<Prediction> resultFuture) {
        resultFuture.complete(Collections.singleton(Prediction.failed(w, "async timeout")));
    }

    private static String truncate(String s) {
        return s == null ? "" : s.length() > 300 ? s.substring(0, 300) + "..." : s;
    }
}
